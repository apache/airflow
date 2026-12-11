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

import json
import sys
from typing import Any
from urllib.parse import unquote

from common_prek_utils import AIRFLOW_ROOT_PATH

VALUES_SCHEMA_FILE = AIRFLOW_ROOT_PATH / "chart/values.schema.json"


def get_unused_definitions(schema: dict[str, Any]) -> set[str]:
    definitions = schema["$defs"]
    used = set()
    visited: set[int] = set()
    pending = list(schema["properties"].values())

    while pending:
        node = pending.pop()
        if not isinstance(node, dict) or id(node) in visited:
            continue
        visited.add(id(node))

        reference = node.get("$ref")
        if isinstance(reference, str) and reference.startswith("#"):
            pointer = unquote(reference[1:])
            if pointer and not pointer.startswith("/"):
                raise ValueError(f"Unsupported local schema reference: {reference}")

            tokens = (
                [part.replace("~1", "/").replace("~0", "~") for part in pointer[1:].split("/")]
                if pointer
                else []
            )
            if len(tokens) >= 2 and tokens[0] == "$defs":
                used.add(tokens[1])

            target: Any = schema
            for token in tokens:
                if isinstance(target, dict) and token in target:
                    target = target[token]
                elif isinstance(target, list) and token.isdigit() and int(token) < len(target):
                    target = target[int(token)]
                else:
                    raise ValueError(f"Cannot resolve schema reference: {reference}")

            if not isinstance(target, (dict, bool)):
                raise ValueError(f"Schema reference does not resolve to a schema: {reference}")

            pending.append(target)

        for keyword in ("properties", "patternProperties", "dependentSchemas"):
            children = node.get(keyword)
            if isinstance(children, dict):
                pending.extend(children.values())

        for keyword in (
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
        ):
            children = node.get(keyword)
            if isinstance(children, dict):
                pending.append(children)
            elif isinstance(children, list):
                pending.extend(children)

    return set(definitions) - used


def main() -> int:
    schema = json.loads(VALUES_SCHEMA_FILE.read_text())
    unused = get_unused_definitions(schema)

    if unused:
        print("Unused chart schema definitions:")
        for name in sorted(unused):
            print(f" - {name}")

        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())

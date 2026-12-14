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
"""Normalise Execution API OpenAPI documents and describe how two of them differ.

Shared by the prek hook that writes version snapshots and by
test_released_versions_frozen.py. Standard library only.
"""

from __future__ import annotations

import json

DIFF_LIMIT = 40


def normalize_schema(schema: dict) -> dict:
    """Drop fields that are not part of the contract and sort keys."""
    normalized = json.loads(json.dumps(schema, sort_keys=True))
    normalized.pop("info", None)
    normalized.pop("servers", None)
    return normalized


def snapshot_name(version: str) -> str:
    return f"v{version.replace('-', '_')}.json"


def render_snapshot(schema: dict) -> str:
    return json.dumps(normalize_schema(schema), indent=2, sort_keys=True) + "\n"


def describe_schema_diff(before: dict, after: dict) -> str:
    """Summarize path and component schema names that differ."""
    lines: list[str] = []
    before_paths = before.get("paths", {})
    after_paths = after.get("paths", {})
    for name in sorted(set(before_paths) | set(after_paths)):
        if name not in before_paths:
            lines.append(f"path added: {name}")
        elif name not in after_paths:
            lines.append(f"path removed: {name}")
        elif before_paths[name] != after_paths[name]:
            lines.append(f"path changed: {name}")

    before_schemas = before.get("components", {}).get("schemas", {})
    after_schemas = after.get("components", {}).get("schemas", {})
    for name in sorted(set(before_schemas) | set(after_schemas)):
        if name not in before_schemas:
            lines.append(f"schema added: {name}")
        elif name not in after_schemas:
            lines.append(f"schema removed: {name}")
        elif before_schemas[name] != after_schemas[name]:
            lines.append(f"schema changed: {name}")

    other_keys = (set(before) | set(after)) - {"paths", "components"}
    for key in sorted(other_keys):
        if before.get(key) != after.get(key):
            lines.append(f"field changed: {key}")

    if not lines:
        return "schema differs"
    if len(lines) > DIFF_LIMIT:
        hidden = len(lines) - DIFF_LIMIT
        lines = lines[:DIFF_LIMIT]
        lines.append(f"... {hidden} more")
    return "\n".join(lines)

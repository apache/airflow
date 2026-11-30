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
"""Fail when a released Execution API version no longer matches its snapshot.

A version date of today or earlier is released. See
contributing-docs/19_execution_api_versioning.rst.
"""

from __future__ import annotations

import datetime
import json
from pathlib import Path

import httpx2
import pytest

from airflow.api_fastapi.execution_api.app import InProcessExecutionAPI
from airflow.api_fastapi.execution_api.versions import bundle

SNAPSHOT_DIR = Path(__file__).parent / "openapi_snapshots"
DIFF_LIMIT = 40


def _released_versions(today: datetime.date) -> list[str]:
    return [
        version for version in bundle.version_values if datetime.date.fromisoformat(str(version)) <= today
    ]


RELEASED_VERSIONS = _released_versions(datetime.date.today())


def _normalize_schema(schema: dict) -> dict:
    """Drop fields that are not part of the contract. Same rule as the prek hook."""
    normalized = json.loads(json.dumps(schema, sort_keys=True))
    normalized.pop("info", None)
    normalized.pop("servers", None)
    return normalized


def _describe_schema_diff(before: dict, after: dict) -> str:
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

    if len(lines) > DIFF_LIMIT:
        hidden = len(lines) - DIFF_LIMIT
        lines = lines[:DIFF_LIMIT]
        lines.append(f"... {hidden} more")
    return "\n".join(lines) if lines else "schema differs"


def _failure_message(version: str, expected: dict, actual: dict) -> str:
    snapshot = f"openapi_snapshots/v{version.replace('-', '_')}.json"
    return (
        f"Released Execution API version {version} no longer matches {snapshot}.\n"
        f"{_describe_schema_diff(expected, actual)}\n"
        "Add the change in a new version file. Do not edit a released version or its snapshot.\n"
        "See contributing-docs/19_execution_api_versioning.rst.\n"
        "Unreleased snapshots are refreshed with:\n"
        "  prek run update-execution-api-version-snapshots --all-files"
    )


@pytest.fixture(scope="module")
def released_schemas() -> dict[str, dict]:
    api = InProcessExecutionAPI()
    client = httpx2.Client(transport=api.transport)
    try:
        found: dict[str, dict] = {}
        for version in RELEASED_VERSIONS:
            response = client.get(f"http://localhost/openapi.json?version={version}")
            response.raise_for_status()
            first = _normalize_schema(response.json())
            again = client.get(f"http://localhost/openapi.json?version={version}")
            again.raise_for_status()
            second = _normalize_schema(again.json())
            if first != second:
                pytest.fail(f"OpenAPI schema for {version} changed between two reads.")
            found[version] = first
        return found
    finally:
        client.close()


def test_a_released_version_exists():
    assert RELEASED_VERSIONS


@pytest.mark.parametrize("version", RELEASED_VERSIONS)
def test_released_openapi_schema_matches_snapshot(version, released_schemas):
    path = SNAPSHOT_DIR / f"v{version.replace('-', '_')}.json"
    assert path.is_file(), (
        f"Released Execution API version {version} has no snapshot at {path.name}.\n"
        "See contributing-docs/19_execution_api_versioning.rst."
    )
    expected = json.loads(path.read_text())
    actual = released_schemas[version]
    if actual != expected:
        pytest.fail(_failure_message(version, expected, actual))

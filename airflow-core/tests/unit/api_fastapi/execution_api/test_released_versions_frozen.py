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

Every version in the bundle except the newest is released. Its snapshot is written
once, when the next version file is added. See contributing-docs/19_execution_api_versioning.rst.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import httpx2
import pytest

from airflow.api_fastapi.execution_api.app import InProcessExecutionAPI
from airflow.api_fastapi.execution_api.versions import bundle

_SHARED_MODULE = (
    Path(__file__).resolve().parents[5] / "scripts" / "ci" / "prek" / "execution_api_schema_snapshot.py"
)
_spec = importlib.util.spec_from_file_location("execution_api_schema_snapshot", _SHARED_MODULE)
assert _spec is not None
assert _spec.loader is not None
schema_snapshot = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(schema_snapshot)

SNAPSHOT_DIR = Path(__file__).parent / "openapi_snapshots"
RELEASED_VERSIONS = sorted(str(version) for version in bundle.version_values)[:-1]


def _failure_message(version: str, expected: dict, actual: dict) -> str:
    snapshot = f"openapi_snapshots/{schema_snapshot.snapshot_name(version)}"
    return (
        f"Released Execution API version {version} no longer matches {snapshot}.\n"
        f"{schema_snapshot.describe_schema_diff(expected, actual)}\n"
        "Add the change in the newest version file. Do not edit a released version or its snapshot.\n"
        "See contributing-docs/19_execution_api_versioning.rst."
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
            first = schema_snapshot.normalize_schema(response.json())
            again = client.get(f"http://localhost/openapi.json?version={version}")
            again.raise_for_status()
            second = schema_snapshot.normalize_schema(again.json())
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
    path = SNAPSHOT_DIR / schema_snapshot.snapshot_name(version)
    assert path.is_file(), (
        f"Released Execution API version {version} has no snapshot at {path.name}.\n"
        "See contributing-docs/19_execution_api_versioning.rst."
    )
    expected = json.loads(path.read_text())
    actual = released_schemas[version]
    if actual != expected:
        pytest.fail(_failure_message(version, expected, actual))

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
#   "rich>=13.6.0",
# ]
# ///
"""Refresh OpenAPI snapshots for unreleased Execution API versions.

A version whose date is today or earlier is released. Its snapshot is the
record of what already shipped and this hook will not rewrite it. A later
date is still open, so the snapshot is rewritten when the schema changes.

See contributing-docs/19_execution_api_versioning.rst.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from datetime import date
from pathlib import Path
from typing import NamedTuple

from check_execution_api_versions import normalize_schema
from common_prek_utils import console

REPO_ROOT = Path(__file__).parents[3].resolve()
SNAPSHOT_DIR = REPO_ROOT.joinpath(
    "airflow-core",
    "tests",
    "unit",
    "api_fastapi",
    "execution_api",
    "openapi_snapshots",
)
GENERATOR = Path(__file__).parent / "generate_execution_api_schema.py"
VERSION_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
DIFF_LIMIT = 40


class SnapshotChange(NamedTuple):
    version: str
    path: Path
    content: str
    released: bool
    action: str
    detail: str


def is_released_version(version: str, *, today: date) -> bool:
    """Return whether ``version`` has already been released as of ``today``."""
    if VERSION_RE.fullmatch(version) is None:
        raise ValueError(f"Unexpected Execution API version {version!r}")
    return date.fromisoformat(version) <= today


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


def generate_schemas(cwd: Path) -> dict[str, dict]:
    """Run the schema generator and return every version's document."""
    # The dev group installs apache-airflow-core[all], which builds gssapi
    # from requests-kerberos. Static check runners have no krb5 headers.
    # Generating the schema only needs the runtime dependencies.
    result = subprocess.run(
        [
            "uv",
            "run",
            "-p",
            "3.12",
            "--frozen",
            "--no-dev",
            "--no-progress",
            "--project",
            "airflow-core",
            "-s",
            str(GENERATOR),
            "--all",
        ],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.strip() or result.stdout.strip()
        raise RuntimeError(f"Schema generation failed: {detail}")
    payload = json.loads(result.stdout)
    if not isinstance(payload, dict) or not payload:
        raise RuntimeError("Schema generator --all did not return any versions.")
    return payload


def plan_snapshot_updates(
    schemas: dict[str, dict],
    snapshot_dir: Path,
    *,
    today: date,
) -> list[SnapshotChange]:
    changes: list[SnapshotChange] = []
    for version, schema in schemas.items():
        released = is_released_version(version, today=today)
        path = snapshot_dir / snapshot_name(version)
        content = render_snapshot(schema)
        existing = path.read_text() if path.is_file() else None
        if existing == content:
            action = "ok"
            detail = ""
        elif released:
            action = "refuse"
            detail = "missing" if existing is None else "changed"
        else:
            action = "write"
            detail = "create" if existing is None else "update"
        changes.append(SnapshotChange(version, path, content, released, action, detail))
    return changes


def _display_path(path: Path) -> Path:
    try:
        return path.relative_to(REPO_ROOT)
    except ValueError:
        return path


def apply_snapshot_updates(changes: list[SnapshotChange]) -> int:
    wrote = [change for change in changes if change.action == "write"]
    refused = [change for change in changes if change.action == "refuse"]
    for change in wrote:
        change.path.parent.mkdir(parents=True, exist_ok=True)
        change.path.write_text(change.content)
        console.print(f"[yellow]Regenerated[/] [cyan]{_display_path(change.path)}[/].")

    for change in refused:
        if change.detail == "missing":
            console.print(
                f"[bold red]ERROR:[/] Released Execution API version {change.version} has no snapshot."
            )
        else:
            console.print(
                f"[bold red]ERROR:[/] Released Execution API version {change.version} changed:\n"
                f"{describe_schema_diff(json.loads(change.path.read_text()), json.loads(change.content))}"
            )
        console.print(
            "The snapshot was not rewritten. Add the change in a new version file.\n"
            "See [cyan]contributing-docs/19_execution_api_versioning.rst[/]."
        )

    if wrote:
        console.print("Review the regenerated unreleased snapshots and re-stage them.")
    return 1 if wrote or refused else 0


def main() -> int:
    try:
        schemas = generate_schemas(REPO_ROOT)
        changes = plan_snapshot_updates(schemas, SNAPSHOT_DIR, today=date.today())
    except Exception as error:
        console.print(f"[bold red]ERROR:[/] {error}")
        return 1
    return apply_snapshot_updates(changes)


if __name__ == "__main__":
    sys.exit(main())

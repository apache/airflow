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
"""Write OpenAPI snapshots for released Execution API versions.

Every version except the newest is released. Its snapshot is written once, in
the change that adds the next version file, and is never rewritten. The newest
version is still open and has no snapshot.

See contributing-docs/19_execution_api_versioning.rst.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

from common_prek_utils import console
from execution_api_schema_snapshot import describe_schema_diff, render_snapshot, snapshot_name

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
SNAPSHOT_RE = re.compile(r"^v\d{4}_\d{2}_\d{2}\.json$")


class SnapshotChange(NamedTuple):
    version: str
    path: Path
    content: str
    action: str
    detail: str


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


def plan_snapshot_updates(schemas: dict[str, dict], snapshot_dir: Path) -> list[SnapshotChange]:
    newest = max(schemas)
    changes: list[SnapshotChange] = []
    for version, schema in schemas.items():
        path = snapshot_dir / snapshot_name(version)
        if version == newest:
            if path.is_file():
                changes.append(SnapshotChange(version, path, "", "delete", "open version"))
            continue
        content = render_snapshot(schema)
        if not path.is_file():
            changes.append(SnapshotChange(version, path, content, "write", "create"))
        elif path.read_text() != content:
            changes.append(SnapshotChange(version, path, content, "refuse", "changed"))

    expected = {snapshot_name(version) for version in schemas}
    if snapshot_dir.is_dir():
        for path in sorted(snapshot_dir.iterdir()):
            if SNAPSHOT_RE.fullmatch(path.name) and path.name not in expected:
                changes.append(SnapshotChange(path.stem, path, "", "delete", "removed version"))
    return changes


def _display_path(path: Path) -> Path:
    try:
        return path.relative_to(REPO_ROOT)
    except ValueError:
        return path


def apply_snapshot_updates(changes: list[SnapshotChange]) -> int:
    for change in changes:
        if change.action == "write":
            change.path.parent.mkdir(parents=True, exist_ok=True)
            change.path.write_text(change.content)
            console.print(
                f"[yellow]Wrote[/] [cyan]{_display_path(change.path)}[/] "
                f"for released version {change.version}."
            )
        elif change.action == "delete":
            change.path.unlink()
            console.print(f"[yellow]Deleted[/] [cyan]{_display_path(change.path)}[/] ({change.detail}).")
        else:
            console.print(
                f"[bold red]ERROR:[/] Released Execution API version {change.version} changed:\n"
                f"{describe_schema_diff(json.loads(change.path.read_text()), json.loads(change.content))}\n"
                "The snapshot was not rewritten. Add the change in the newest version file.\n"
                "See [cyan]contributing-docs/19_execution_api_versioning.rst[/]."
            )

    if any(change.action != "refuse" for change in changes):
        console.print("Stage the written and deleted snapshots and run the hook again.")
    return 1 if changes else 0


def main() -> int:
    try:
        schemas = generate_schemas(REPO_ROOT)
        changes = plan_snapshot_updates(schemas, SNAPSHOT_DIR)
    except Exception as error:
        console.print(f"[bold red]ERROR:[/] {error}")
        return 1
    return apply_snapshot_updates(changes)


if __name__ == "__main__":
    sys.exit(main())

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
"""
Fail when a released YAML Dag schema version changes.

This mirrors :mod:`scripts.ci.prek.check_supervisor_schemas_versions` for the
YAML Cadwyn bundle. Documents pin their format to a published ``$schema``, so
once a schema date is released, changing the snapshot without recording the
change as a new dated version reinterprets documents already pinned to it.

A change to a schema source file or to the committed snapshot passes when any
of these holds, checked in order:

1. Something under ``versions/`` changed too. A version update is trusted.
2. The snapshot is unchanged in the commit being checked. Its base is the
   ``--from-ref`` when one is given, else ``HEAD`` while a commit is being made.
3. The snapshot matches the one on the target branch.
4. The head (newest) version is unreleased: it is dated after the newest final
   release in ``RELEASE_NOTES.rst`` on the target branch, which is read there so
   a branch that is not rebased still sees newer releases. A version in progress
   has an ``(unreleased)`` header there until its final release, so alphas,
   betas and release candidates do not count. If no dated header is found, the
   check fails.

The paired ``generate-yaml-importer-schema-snapshot`` hook guarantees the
snapshot tracks the models, so the committed file is the source of truth here.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple

from common_prek_utils import console, get_remote_for_main

SCHEMA_DIR = Path("task-sdk/src/airflow/sdk/importers/yaml_importer")
SNAPSHOT_PATH = SCHEMA_DIR.joinpath("schema.json")
MODELS_PATH = SCHEMA_DIR.joinpath("models.py")
VERSIONS_DIR = SCHEMA_DIR.joinpath("versions")
VERSIONS_INIT_PATH = VERSIONS_DIR.joinpath("__init__.py")
RELEASE_NOTES_PATH = Path("RELEASE_NOTES.rst")

# A ``Version("YYYY-MM-DD", ...)`` entry of the bundle. The source is parsed, not
# imported, so the hook does not need Cadwyn.
VERSION_DATE_PATTERN = re.compile(r'\bVersion\(\s*"(?P<date>\d{4}-\d{2}-\d{2})"')
# A release header, such as ``Airflow 3.4.0 (2026-11-06)`` or ``Airflow 3.5.0 (unreleased)``.
RELEASE_HEADER_PATTERN = re.compile(
    r"^Airflow (?P<version>\d+\.\d+\.\d+) \((?P<date>\d{4}-\d{2}-\d{2}|unreleased)\)$", re.MULTILINE
)


class Release(NamedTuple):
    version: str
    date: str


def get_target_branch() -> str:
    """Branch to compare against. GITHUB_BASE_REF for PRs, DEFAULT_BRANCH in CI, else main."""
    return os.environ.get("GITHUB_BASE_REF") or os.environ.get("DEFAULT_BRANCH") or "main"


def get_changed_files(filenames: list[str]) -> list[str]:
    """Get changed files. Uses filenames from prek when provided, else staged files for local runs."""
    if filenames:
        return filenames
    result = subprocess.run(
        ["git", "diff", "--cached", "--name-only"],
        capture_output=True,
        text=True,
        check=True,
    )
    return [f for f in result.stdout.strip().splitlines() if f]


def _target_ref() -> str:
    """Fetch and return the target-branch ref to compare against."""
    remote = get_remote_for_main()
    target_branch = get_target_branch()
    subprocess.run(["git", "fetch", remote, target_branch], capture_output=True, check=False)
    return f"{remote}/{target_branch}"


def _base_ref() -> str | None:
    """
    Return the ref the checked commit is based on, or ``None`` if it is unknown.

    prek passes ``--from-ref`` to hooks as ``PRE_COMMIT_FROM_REF``. Without it,
    staged changes in the schema directory mean a commit is being made on top of
    ``HEAD``. Otherwise the checked-out tree is already committed (as when CI
    checks a list of files), so comparing it with ``HEAD`` would always find it
    unchanged.
    """
    if from_ref := os.environ.get("PRE_COMMIT_FROM_REF"):
        return from_ref
    staged = subprocess.run(
        ["git", "diff", "--cached", "--quiet", "--", SCHEMA_DIR.as_posix()], capture_output=True, check=False
    )
    return "HEAD" if staged.returncode == 1 else None


def _file_at(ref: str, path: Path) -> str | None:
    """Return the content of *path* at *ref*, or ``None`` if it does not exist there."""
    result = subprocess.run(
        ["git", "show", f"{ref}:{path.as_posix()}"],
        capture_output=True,
        text=True,
        check=False,
    )
    return result.stdout if result.returncode == 0 else None


def head_version(versions_init: str) -> str | None:
    """Return the newest date in the bundle's ``Version(...)`` entries, or ``None`` if there is none."""
    return max(VERSION_DATE_PATTERN.findall(versions_init), default=None)


def latest_release(release_notes: str) -> Release | None:
    """
    Return the newest final Airflow release recorded in the release notes, if any.

    The notes are newest-first. A version in progress has an ``(unreleased)``
    header, which is skipped; the first dated header is the newest release.
    """
    for match in RELEASE_HEADER_PATTERN.finditer(release_notes):
        if match["date"] != "unreleased":
            return Release(match["version"], match["date"])
    return None


def main() -> int:
    changed_files = get_changed_files(sys.argv[1:])
    changed_paths = [Path(f) for f in changed_files]
    schema_source_files = [f for f in changed_paths if f in (MODELS_PATH, SNAPSHOT_PATH)]
    version_files = [f for f in changed_paths if f.is_relative_to(VERSIONS_DIR)]

    if not schema_source_files:
        return 0
    if version_files:
        # A version update accompanies the change -- trust the contributor.
        return 0

    snapshot = SNAPSHOT_PATH.read_text()
    if (base := _base_ref()) is not None and snapshot == _file_at(base, SNAPSHOT_PATH):
        console.print(f"[green]Snapshot unchanged since {base}:[/] this commit does not change the schema.")
        return 0

    ref = _target_ref()
    target_snapshot = _file_at(ref, SNAPSHOT_PATH)
    if target_snapshot is None:
        # The snapshot is being introduced in this PR -- nothing on the target
        # branch to compare against. The check activates once it merges.
        console.print(
            "[yellow]Skipping YAML importer schema version check:[/] target branch "
            "has no schema snapshot yet. The check activates once this PR merges."
        )
        return 0
    if snapshot == target_snapshot:
        console.print("[green]Snapshot unchanged:[/] source changes do not affect the YAML importer schema.")
        return 0

    head = head_version(VERSIONS_INIT_PATH.read_text())
    release = latest_release(_file_at(ref, RELEASE_NOTES_PATH) or "")
    if head is not None and release is not None and head > release.date:
        console.print(
            f"[green]Head version {head} is unreleased[/] (newest release is {release.version} "
            f"on {release.date}), so it may still change."
        )
        return 0

    console.print("[bold red]ERROR:[/] YAML importer schema changed but no version was updated.")
    console.print("")
    console.print("The following files were changed:")
    for f in schema_source_files:
        console.print(f"  - [magenta]{f}[/]")
    console.print("")
    if head is None:
        reason = f"No ``Version(...)`` entry was found in [cyan]{VERSIONS_INIT_PATH}[/]."
    elif release is None:
        reason = (
            f"No dated ``Airflow X.Y.Z (YYYY-MM-DD)`` header was found in [cyan]{RELEASE_NOTES_PATH}[/]\n"
            f"on [cyan]{ref}[/], so whether head version {head} is released cannot be told."
        )
    else:
        reason = f"Head version {head} is released: Airflow {release.version} shipped on {release.date}."
    console.print(
        f"The committed snapshot differs from [cyan]{ref}[/]. {reason}\n"
        "\n"
        "Once a schema date is released, changing it reinterprets documents pinned to that\n"
        "version. Record the change as a new dated version carrying a ``VersionChange`` under:\n"
        f"  [cyan]{VERSIONS_DIR}/[/]\n"
        "(as the supervisor and execution-api bundles do), then regenerate the snapshot."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())

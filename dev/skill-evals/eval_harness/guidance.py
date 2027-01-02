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
"""What agents read for instructions, and the versions of it each case is asked with."""

from __future__ import annotations

import os
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from eval_harness import repo
from eval_harness.repo import run_git
from eval_harness.subjects import SKILL_LINK_DIRS, SKILLS_DIR

if TYPE_CHECKING:
    from eval_harness.suites import Suite

AGENTS_MD_NAME = "AGENTS.md"
GIT_SYMLINK_MODE = "120000"
GIT_EXECUTABLE_MODE = "100755"
DEFAULT_FILE_MODE = "100644"

# Agents take guidance from every AGENTS.md, the skills and the per-agent links to them.
# A workspace gets all of it from one version, so a skill and its links travel together.
SKILL_DIRS = (SKILLS_DIR, *SKILL_LINK_DIRS)
# The same set as .gitignore patterns, to leave guidance out of the exported base.
GUIDANCE_PATTERNS = (AGENTS_MD_NAME, *(f"/{folder}/" for folder in SKILL_DIRS))


@dataclass(frozen=True)
class GuidanceFile:
    """One guidance file as git stores it: its mode, and its content or symlink target."""

    mode: str
    content: bytes


@dataclass(frozen=True)
class Version:
    """One version of all guidance, by repo-relative path: what one workspace is given."""

    label: str
    guidance: dict[str, GuidanceFile]


def is_guidance(path: str) -> bool:
    """Return whether an agent takes guidance from the repo-relative ``path``."""
    if path.startswith(f"{repo.EVAL_DIR}/"):
        return False
    return Path(path).name == AGENTS_MD_NAME or path.startswith(tuple(f"{d}/" for d in SKILL_DIRS))


def is_under(path: str, folders_or_files: list[str]) -> bool:
    return any(
        path == entry.rstrip("/") or path.startswith(f"{entry.rstrip('/')}/") for entry in folders_or_files
    )


def read_guidance(ref: str | None) -> dict[str, GuidanceFile]:
    """Return all guidance at commit ``ref``, or in the checkout when None, by path.

    The checkout counts untracked files, as an agent working there would see them,
    and leaves out ignored and deleted ones.
    """
    if ref is None:
        names = run_git(["ls-files", "-z", "--cached", "--others", "--exclude-standard"])
        guidance = {}
        for name in filter(is_guidance, set(names.split("\0")) - {""}):
            path = repo.REPO_ROOT / name
            if path.is_symlink():
                guidance[name] = GuidanceFile(GIT_SYMLINK_MODE, os.fsencode(os.readlink(path)))
            elif path.is_file():
                mode = GIT_EXECUTABLE_MODE if os.access(path, os.X_OK) else DEFAULT_FILE_MODE
                guidance[name] = GuidanceFile(mode, path.read_bytes())
        return guidance
    entries = []
    for entry in filter(None, run_git(["ls-tree", "-r", "-z", "--full-tree", ref]).split("\0")):
        meta, name = entry.split("\t", 1)
        mode, kind, object_id = meta.split()
        # Submodules (commit entries) are not files an agent reads.
        if kind == "blob" and is_guidance(name):
            entries.append((name, mode, object_id))
    contents = read_blobs([object_id for _, _, object_id in entries])
    return {name: GuidanceFile(mode, content) for (name, mode, _), content in zip(entries, contents)}


def read_blobs(object_ids: list[str]) -> list[bytes]:
    """Return the content of each git blob, in order, read in one git call."""
    output = subprocess.run(
        ["git", "-C", str(repo.REPO_ROOT), "cat-file", "--batch"],
        input="".join(f"{object_id}\n" for object_id in object_ids).encode(),
        capture_output=True,
        check=True,
    ).stdout
    blobs = []
    position = 0
    for _ in object_ids:
        header_end = output.index(b"\n", position)
        size = int(output[position:header_end].split()[2])
        blobs.append(output[header_end + 1 : header_end + 1 + size])
        position = header_end + 1 + size + 1
    return blobs


def find_ignored_skill_entries() -> list[str]:
    """Return what sits in the skill folders of the checkout but is ignored by .gitignore.

    The working version leaves these out, as a commit would: a new skill's link stays
    ignored until .gitignore lists it.
    """
    output = run_git(
        ["ls-files", "-z", "--others", "--ignored", "--exclude-standard", "--directory", "--", *SKILL_DIRS]
    )
    return sorted(name.rstrip("/") for name in output.split("\0") if name)


def list_versions(suite: Suite, base_sha: str, full: bool) -> list[Version]:
    """Return the versions every case is asked with: main, working (if changed), baseline (if full)."""
    main_guidance = read_guidance(base_sha)
    versions = [Version("main", main_guidance)]
    working_guidance = read_guidance(None)

    def select_tested(guidance: dict[str, GuidanceFile]) -> dict[str, GuidanceFile]:
        return {name: file for name, file in guidance.items() if is_under(name, suite.subject)}

    # Only a change to what the suite tests asks for a working version. That version
    # then carries every guidance change, as an agent in the checkout would see them.
    if select_tested(working_guidance) != select_tested(main_guidance):
        versions.append(Version("working", working_guidance))
    if full:
        # A skill suite's baseline has no skill at all, not just less of it.
        removed = [f"{folder}/{suite.skill}" for folder in SKILL_DIRS] if suite.skill else suite.subject
        baseline = {name: file for name, file in main_guidance.items() if not is_under(name, removed)}
        versions.append(Version("baseline", baseline))
    return versions

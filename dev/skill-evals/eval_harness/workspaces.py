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
"""The folders the agents work in: an exported base of the repository plus one version of the guidance."""

from __future__ import annotations

import os
import re
import shutil
from pathlib import Path

from eval_harness import repo
from eval_harness.guidance import GIT_EXECUTABLE_MODE, GIT_SYMLINK_MODE, GUIDANCE_PATTERNS, GuidanceFile
from eval_harness.repo import run_git


class EvalFolder:
    """The temporary folder of one eval: the exported bases, the workspaces and promptfoo configs."""

    def __init__(self, root: Path, base_sha: str):
        self.root = root
        self.base_sha = base_sha
        self._bases: dict[tuple[str, ...], Path] = {}

    def get_base(self, exclude_files: tuple[str, ...]) -> Path:
        """Return the base without guidance, the eval's files and ``exclude_files``, exporting it on first use."""
        if exclude_files not in self._bases:
            dest = self.root / f"base-{len(self._bases) + 1}"
            export_tree(self.base_sha, dest, [f"/{repo.EVAL_DIR}/", *GUIDANCE_PATTERNS, *exclude_files])
            self._bases[exclude_files] = dest
        return self._bases[exclude_files]


def export_tree(sha: str, dest: Path, exclude: list[str]) -> list[str]:
    """Write the files tracked at commit ``sha`` into ``dest``, leaving out those ``exclude`` matches.

    ``exclude`` holds .gitignore patterns. Creates ``dest`` without any git history and
    returns the repo-relative paths that were left out. The repository is left untouched.
    """
    # Not a clone: the agent must not find later commits, other branches or the commits
    # that added an answer. Not `git archive` either: .gitattributes marks
    # contributing-docs/, newsfragments and more export-ignore, and an agent should
    # still see those. A temporary index exports every tracked file and writes nothing
    # to the repo's own .git, so the eval also runs where .git is read-only.
    index = dest.parent / f"{dest.name}.index"
    env = {**os.environ, "GIT_INDEX_FILE": str(index)}
    try:
        run_git(["read-tree", sha], env)
        excluded: list[str] = []
        # Matched in the index, so a left-out file is never written to disk. git refuses
        # --ignored without a pattern.
        if exclude:
            listed = run_git(
                ["ls-files", "-z", "--cached", "--ignored", *(f"--exclude={p}" for p in exclude)], env
            )
            excluded = sorted(name for name in listed.split("\0") if name)
        # Not `git rm --cached`: it checks each file against the checkout's HEAD and working
        # tree, and refuses when a branch has changed the eval's files since sha.
        if excluded:
            run_git(["update-index", "--force-remove", "--", *excluded], env)
        run_git(["checkout-index", "--all", f"--prefix={dest}/"], env)
    finally:
        index.unlink(missing_ok=True)
    return excluded


def write_guidance(workspace: Path, guidance: dict[str, GuidanceFile]) -> None:
    """Write ``guidance`` into ``workspace`` as new files, symlinks as symlinks.

    The base holds no guidance, so no file written here is shared with it by a hard link.
    """
    for name, file in guidance.items():
        target = workspace / name
        target.parent.mkdir(parents=True, exist_ok=True)
        if file.mode == GIT_SYMLINK_MODE:
            target.symlink_to(os.fsdecode(file.content))
        else:
            target.write_bytes(file.content)
            if file.mode == GIT_EXECUTABLE_MODE:
                target.chmod(0o755)


def create_workspace(path: Path, base: Path, guidance: dict[str, GuidanceFile]) -> Path:
    """Create the workspace for one version: the base with that version's guidance.

    Creates ``path``; the base is left as it was.
    """
    # Hard links make a workspace cost directory entries rather than another copy of the
    # repository. Safe because agents get read-only access and the guidance, which the
    # base does not have, is written as new files.
    shutil.copytree(base, path, symlinks=True, copy_function=os.link)
    write_guidance(path, guidance)
    return path


def slugify(label: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "-", label).strip("-")

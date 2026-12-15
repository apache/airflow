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
"""The checkouts the agents work in, one per arm."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

from eval_harness import repo
from eval_harness.repo import run_git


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


def prepare_base(sha: str, dest: Path, skill_name: str | None = None) -> Path:
    """Export commit ``sha`` as the base every arm is made from, and return it.

    Leaves out the eval's own files, and the guidance files each arm writes for its
    version (the root AGENTS.md and the tested skill's SKILL.md), so an arm adds them as
    new files instead of writing through a link it shares with the base.
    """
    exclude = [f"/{repo.EVAL_DIR}/", "/AGENTS.md"]
    if skill_name:
        exclude.append(f"/.agents/skills/{skill_name}/SKILL.md")
    export_tree(sha, dest, exclude)
    return dest


def create_arm(
    work_dir: Path,
    name: str,
    base_dir: Path,
    agents_file: Path | None,
    skill_name: str | None = None,
    skill_file: Path | None = None,
) -> Path:
    """Create an arm from the base with the specified AGENTS.md and optional SKILL.md.

    Creates ``work_dir/name``; the base is left as it was.
    """
    arm_dir = work_dir / name
    # Hard links make an arm cost directory entries rather than another copy of the
    # repository. Safe only because agents get read-only access and the guidance below
    # is written as new files: the base has none.
    shutil.copytree(base_dir, arm_dir, symlinks=True, copy_function=os.link)
    if agents_file is not None:
        shutil.copy2(agents_file, arm_dir / "AGENTS.md")

    if skill_name and skill_file:
        skill_dir = arm_dir / ".agents" / "skills" / skill_name
        skill_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(skill_file, skill_dir / "SKILL.md")

    return arm_dir

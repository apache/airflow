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

import shutil
import sys
from pathlib import Path

from eval_harness import repo
from eval_harness.repo import run


def create_arm(
    work_dir: Path,
    name: str,
    base_sha: str,
    agents_file: Path | None,
    skill_name: str | None = None,
    skill_file: Path | None = None,
) -> Path:
    """Create an arm checkout with the specified AGENTS.md and optional SKILL.md.

    A shared clone, unlike ``git worktree add``, writes nothing into the main
    repo's ``.git``, so the eval also runs where that is read-only, such as an
    agent sandbox.
    """
    arm_dir = work_dir / name
    for cmd in (
        ["git", "clone", "--quiet", "--shared", "--no-checkout", str(repo.REPO_ROOT), str(arm_dir)],
        # Global hooks (e.g. a post-checkout hook) must not run in a throwaway clone.
        [
            "git",
            "-C",
            str(arm_dir),
            "-c",
            "core.hooksPath=/dev/null",
            "checkout",
            "--quiet",
            "--detach",
            base_sha,
        ],
    ):
        result = run(cmd)
        if result.returncode != 0:
            print(
                f"Error: '{' '.join(cmd[:4])} ...' failed for arm '{name}':\n{result.stderr.strip()}",
                file=sys.stderr,
            )
            sys.exit(1)

    # A base branch that still tracks the CLAUDE.md symlink would make the SDK
    # read CLAUDE.md files only (skipping nested AGENTS.md), unlike the other arms.
    (arm_dir / "CLAUDE.md").unlink(missing_ok=True)
    if agents_file is None:
        (arm_dir / "AGENTS.md").unlink(missing_ok=True)
    else:
        shutil.copy2(agents_file, arm_dir / "AGENTS.md")

    if skill_name and skill_file:
        skill_dir = arm_dir / ".agents" / "skills" / skill_name
        skill_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(skill_file, skill_dir / "SKILL.md")

    return arm_dir

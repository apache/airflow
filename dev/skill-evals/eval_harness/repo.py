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
"""Where the harness finds the repository, and how it runs commands in it."""

from __future__ import annotations

import subprocess
from pathlib import Path

from eval_harness.exceptions import EvalSetupError

# dev/skill-evals/eval_harness/repo.py
REPO_ROOT = Path(__file__).resolve().parents[3]
# The eval's own folder, relative to REPO_ROOT. Left out of every workspace: the cases
# and their expected answers live here.
EVAL_DIR = Path(__file__).resolve().parents[1].relative_to(REPO_ROOT).as_posix()
BUILD_DIR = REPO_ROOT / ".build"


def run(cmd: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, check=False, **kwargs)


def resolve_base_branch() -> str:
    """Return ``main``, or the current branch where no ``main`` branch exists."""
    result = run(["git", "-C", str(REPO_ROOT), "rev-parse", "--verify", "main"])
    if result.returncode == 0:
        return "main"
    return run(["git", "-C", str(REPO_ROOT), "rev-parse", "--abbrev-ref", "HEAD"]).stdout.strip()


def git_show_file(base_branch: str, path: str, dest: Path) -> bool:
    result = run(["git", "-C", str(REPO_ROOT), "show", f"{base_branch}:{path}"])
    if result.returncode != 0:
        return False
    dest.write_text(result.stdout)
    return True


def run_git(args: list[str], env: dict[str, str]) -> str:
    """Run a git command in the repository and return its output."""
    result = run(["git", "-C", str(REPO_ROOT), *args], env=env)
    if result.returncode != 0:
        raise EvalSetupError(f"'git {' '.join(args[:2])} ...' failed:\n{result.stderr.strip()}")
    return result.stdout

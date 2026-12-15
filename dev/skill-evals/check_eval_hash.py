#!/usr/bin/env python3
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
"""Verify the skill-eval ran against the current guidance files.

``dev/skill-evals/eval.py`` records a hash of its inputs in
``dev/skill-evals/last-eval-hash.txt`` after every completed run. This hook
recomputes the hash from the current file contents and fails when AGENTS.md
or the eval cases changed without a re-run. A skill with its own suite under
``dev/skill-evals/skills/<name>/`` is checked the same way against the hash in
that suite, recorded by a ``SKILL_NAME=<name>`` run. The hash proves the eval
*ran* on this exact content — not that all cases passed.

The comparison is pure file content — no git state — so the hook behaves
identically at commit time, at push time, and in CI (``prek --all-files``).
"""

from __future__ import annotations

import sys

from eval_harness.hashing import (
    compute_guidance_hash,
    compute_skill_hash,
    eval_command,
    read_recorded_hash,
    skill_suites,
)
from eval_harness.repo import REPO_ROOT

AGENTS_FILE = REPO_ROOT / "AGENTS.md"
CASES_DIR = REPO_ROOT / "dev" / "skill-evals" / "cases"
HASH_FILE = REPO_ROOT / "dev" / "skill-evals" / "last-eval-hash.txt"
SKILLS_DIR = REPO_ROOT / ".agents" / "skills"
SKILL_EVALS_DIR = REPO_ROOT / "dev" / "skill-evals" / "skills"


def main() -> int:
    stale: list[str] = []
    if compute_guidance_hash(AGENTS_FILE, CASES_DIR) != read_recorded_hash(HASH_FILE):
        stale.append(
            "AGENTS.md or dev/skill-evals/cases/ changed without re-running the"
            " skill-eval\n(dev/skill-evals/last-eval-hash.txt does not match).\n"
            "\n"
            f"  Run:  {eval_command()}\n"
            "        then commit the updated dev/skill-evals/last-eval-hash.txt"
        )
    for suite_dir in skill_suites(SKILL_EVALS_DIR):
        name = suite_dir.name
        skill_file = SKILLS_DIR / name / "SKILL.md"
        if not skill_file.is_file():
            stale.append(
                f"dev/skill-evals/skills/{name}/ has cases, but .agents/skills/{name}/SKILL.md"
                " does not exist.\n  Rename or remove the suite along with the skill."
            )
            continue
        hash_file = suite_dir / "last-eval-hash.txt"
        if compute_skill_hash(skill_file, suite_dir) != read_recorded_hash(hash_file):
            stale.append(
                f"The {name} skill or its cases changed without re-running its skill-eval\n"
                f"(dev/skill-evals/skills/{name}/last-eval-hash.txt does not match).\n"
                "\n"
                f"  Run:  {eval_command(name)}\n"
                f"        then commit the updated dev/skill-evals/skills/{name}/last-eval-hash.txt"
            )
    if not stale:
        return 0
    print(
        "\n\n".join(stale) + "\n"
        "\n"
        "  WIP commit: SKIP=check-eval-hash git commit ...\n"
        "  Can't run the eval? Ask a maintainer to run it and push the updated\n"
        "  hash file to your PR branch (see dev/skill-evals/README.md).",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

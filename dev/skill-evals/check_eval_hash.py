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
"""Check that every skill-eval suite was rerun after what it tests or its cases changed.

``eval.py`` records a hash of each suite after a complete run. This hook recomputes
each hash and fails when any of them changed since. The hash is computed from the files
alone, so it shows that a rerun is due; it cannot prove that one happened, and it says
nothing about whether the cases passed. Files that no suite tests are not checked.
``eval_harness.subjects`` says what each suite tests, and ``eval_harness.hashing`` what
its hash covers.
"""

from __future__ import annotations

import sys
from pathlib import Path

from eval_harness import hashing, repo, subjects
from eval_harness.exceptions import EvalSetupError
from eval_harness.hashing import build_eval_command, is_suite_stale
from eval_harness.subjects import find_suite_dirs, get_suite_name, list_files

# Where suites lived before suites/, relative to the eval folder. A branch that started
# before the move can still add a suite there without a merge conflict, and no run would
# read it. Remove this check once no open pull request predates the move.
OLD_LAYOUT_PATHS = ("skills", "cases", "last-eval-hash.txt")


def find_old_layout_files(suites_dir: Path, repo_root: Path) -> list[str]:
    """Return the repo-relative files at the eval's old suite paths."""
    eval_dir = suites_dir.parent.relative_to(repo_root)
    return list_files(repo_root, [Path(eval_dir, name).as_posix() for name in OLD_LAYOUT_PATHS])


def main() -> int:
    suites_dir = subjects.SUITES_DIR
    if old_files := find_old_layout_files(suites_dir, repo.REPO_ROOT):
        print(
            "Error: no skill-eval run reads these files, which use the old suite layout:\n"
            + "".join(f"  {name}\n" for name in old_files)
            + "Move each suite to dev/skill-evals/suites/<name>/ with a cases.yaml and a\n"
            "schema.json (see dev/skill-evals/README.md), then run it to record its hash.",
            file=sys.stderr,
        )
        return 1
    try:
        stale = [
            get_suite_name(suite_dir, suites_dir)
            for suite_dir in find_suite_dirs(suites_dir)
            if is_suite_stale(suite_dir, suites_dir, repo.REPO_ROOT, hashing.RUN_VERSION)
        ]
    except EvalSetupError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    if not stale:
        return 0
    names = ", ".join(stale)
    print(
        f"Skill-eval suite(s) changed without a rerun: {names}\n"
        "(what they test, their cases or the eval's RUN_VERSION differ from <suite>/last-eval-hash.txt).\n"
        "\n"
        f"  Run:  {build_eval_command()}\n"
        "        (it runs exactly the suites listed above)\n"
        "        then commit the updated dev/skill-evals/suites/<suite>/last-eval-hash.txt\n"
        "\n"
        "  WIP commit: SKIP=check-eval-hash git commit ...\n"
        "  Can't run the eval? Ask a maintainer to run it and push the updated\n"
        "  hash file to your PR branch (see dev/skill-evals/README.md).",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

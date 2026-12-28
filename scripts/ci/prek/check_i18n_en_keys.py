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
# /// script
# requires-python = ">=3.11,<3.12"
# dependencies = [
#   "rich>=13.6.0",
# ]
# ///
"""
Fail when the text of an English UI string changes but its key does not.

The other locales keep their translation of the old text, and no other check reports it.
Under a new key, the string is reported as a missing translation instead.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

from common_prek_utils import (
    AIRFLOW_ROOT_PATH,
    console,
    read_airflow_branch,
    resolve_commit,
)

EN_LOCALE = "airflow-core/src/airflow/ui/public/i18n/locales/en"
SKIP_LABEL = "skip translation key check"

# Namespace (the file name) to flattened key to text.
Texts = dict[str, dict[str, str]]


def run_git(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], cwd=AIRFLOW_ROOT_PATH, capture_output=True, text=True, check=False)


def flatten_keys(node: dict[str, Any], prefix: str = "") -> dict[str, str]:
    texts: dict[str, str] = {}
    for name, value in node.items():
        if isinstance(value, dict):
            texts.update(flatten_keys(value, f"{prefix}{name}."))
        else:
            texts[f"{prefix}{name}"] = str(value)
    return texts


def read_current_texts() -> Texts:
    files = (AIRFLOW_ROOT_PATH / EN_LOCALE).glob("*.json")
    return {file.stem: flatten_keys(json.loads(file.read_text(encoding="utf-8"))) for file in files}


def read_texts_at(commit: str) -> Texts:
    listing = run_git("ls-tree", "--name-only", commit, f"{EN_LOCALE}/")
    listing.check_returncode()
    texts: Texts = {}
    for name in listing.stdout.splitlines():
        if name.endswith(".json"):
            content = run_git("show", f"{commit}:{name}")
            content.check_returncode()
            texts[Path(name).stem] = flatten_keys(json.loads(content.stdout))
    return texts


def normalize_text(text: str) -> str:
    """Drop what no translation depends on: letter case, spacing and number formats."""
    without_formats = re.sub(r"\{\{\s*([^{},\s]+)\s*(?:,\s*number\s*)?\}\}", r"{{\1}}", text)
    # The names of variables and keys are case-sensitive.
    parts = re.split(r"(\{\{[^{}]*\}\}|\$t\([^()]*\))", " ".join(without_formats.split()))
    return "".join(part if index % 2 else part.casefold() for index, part in enumerate(parts))


def find_changed_texts(old: Texts, new: Texts) -> list[tuple[str, str, str]]:
    """Return ``namespace:key``, the old text and the new text of each key that kept its name."""
    changed = []
    for namespace in sorted(old.keys() & new.keys()):
        for key in sorted(old[namespace].keys() & new[namespace].keys()):
            before, after = old[namespace][key], new[namespace][key]
            if normalize_text(before) != normalize_text(after):
                changed.append((f"{namespace}:{key}", before, after))
    return changed


def find_ci_base() -> str | None:
    """
    Return the base branch commit a pull request is merged into, ``None`` if this is not such a merge.

    CI checks a pull request, also one tested in a fork, as a merge whose first parent is the base.
    A commit pushed to a branch is not a merge. It was checked in its pull request, where the label
    may have allowed it.
    """
    # Read from the commit itself, as a shallow clone hides the parents from ``git rev-parse``.
    header = run_git("cat-file", "-p", "HEAD").stdout.partition("\n\n")[0]
    parents = re.findall(r"^parent (\S+)$", header, re.MULTILINE)
    if len(parents) != 2:
        return None
    if resolve_commit(parents[0]) is None:
        run_git("fetch", "--no-tags", "--depth=1", "origin", parents[0]).check_returncode()
    return parents[0]


def find_local_base() -> str | None:
    """Return where the branch started, so that a key it adds can still be reworded."""
    # A remote that is rarely fetched, often the fork, gives a start that is too old. Take the latest.
    targets = run_git("for-each-ref", "--format=%(refname)", f"refs/remotes/*/{read_airflow_branch()}")
    starts = [run_git("merge-base", target, "HEAD").stdout.strip() for target in targets.stdout.split()]
    if starts := [start for start in starts if start]:
        return run_git("merge-base", "--independent", *starts).stdout.split()[0]
    return None


def main() -> int:
    try:
        base = find_ci_base() if os.environ.get("CI") else find_local_base()
        if base is None:
            return 0
        changed = find_changed_texts(read_texts_at(base), read_current_texts())
    except subprocess.CalledProcessError as error:
        console.print(f"[red]Could not read the English texts to compare with:[/] {error.stderr.strip()}")
        return 1
    if not changed:
        return 0

    console.print("[red]The English text changed, but the key did not:[/]\n")
    for name, before, after in changed:
        console.print(f"  {name}", style="cyan", markup=False)
        console.print(f"    - {before}", markup=False)
        console.print(f"    + {after}", markup=False)
    console.print(
        "\nOther locales keep their translation of the old text, and nothing reports it as outdated.\n"
        "Rename the key everywhere it is used, and remove the old key from the other locales. They show\n"
        "English until the new key is translated.\n\n"
        "If the existing translations are still correct, for example after a typo fix or when the\n"
        f"text looks the same in the UI, ask a committer to add the '{SKIP_LABEL}' label\n"
        "to the pull request. Then push a commit, or close and reopen the pull request. Re-running the\n"
        "failed job does not pick up the label.\n"
        "To commit locally, set SKIP=check-i18n-en-keys."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())

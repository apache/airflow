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
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path


def get_docs_root(path: Path) -> Path | None:
    parts = path.parts
    if path.suffix != ".rst" or len(parts) < 2:
        return None
    if parts[0] in {"airflow-core", "airflow-ctl", "chart"} and parts[1] == "docs":
        return Path(*parts[:2])
    if parts[0] in {"docker-stack-docs", "providers-summary-docs"}:
        return Path(parts[0])
    if parts[0] in {"providers", "deprecated-providers"} and "docs" in parts[2:-1]:
        return Path(*parts[: parts.index("docs", 2) + 1])
    return None


def get_redirects_entry_state(root: str, to_ref: str | None, redirects: Path) -> tuple[str, str]:
    # What redirects.txt is at the target: ("blob", "") for a readable file,
    # ("missing", "") when there is no entry, ("unreadable", reason) for a
    # directory, submodule, symlink, conflicted entry, or a failed probe.
    # Only a blob may be parsed: `git show` prints a directory's tree
    # listing on stdout, and its lines would otherwise be mistaken for
    # redirect entries.
    if to_ref is None:
        command = ["git", "ls-files", "-s", "--", redirects.as_posix()]
    else:
        command = ["git", "ls-tree", to_ref, "--", redirects.as_posix()]
    result = subprocess.run(command, cwd=root, capture_output=True, text=True, check=False)
    if result.returncode:
        return "unreadable", f"entry check failed: {result.stderr.strip() or result.returncode}"
    lines = result.stdout.splitlines()
    if not lines:
        return "missing", ""
    target = redirects.as_posix()
    for line in lines:
        meta, _, path = line.partition("\t")
        if path != target:
            continue
        mode, _, rest = meta.partition(" ")
        if to_ref is None:
            _, _, stage = rest.partition(" ")
            if stage != "0":
                return "unreadable", "is conflicted"
        else:
            objtype, _, _ = rest.partition(" ")
            if objtype == "tree":
                return "unreadable", "is a directory"
            if objtype == "commit":
                return "unreadable", "is a submodule"
        if mode == "120000":
            return "unreadable", "is a symlink"
        if mode not in {"100644", "100755"}:
            return "unreadable", "is not a regular file"
        return "blob", ""
    return "unreadable", "is a directory"


def main() -> int:
    from_ref = os.environ.get("PRE_COMMIT_FROM_REF")
    to_ref = os.environ.get("PRE_COMMIT_TO_REF", "HEAD")
    # Three-dot range: diff from the merge base, so a doc moved on the
    # from-ref after the branch point does not fail the hook on a stale branch.
    # Histories with no merge base fail closed here instead of diffing, unless
    # the clone is shallow (see below).
    diff_range = [f"{from_ref}...{to_ref}"] if from_ref else ["--cached"]
    try:
        root = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"], check=True, capture_output=True, text=True
        ).stdout.rstrip("\n")
        if from_ref:
            # Three-dot silently picks one merge base when several exist, so
            # the diff would be ambiguous; fail closed instead.
            bases = subprocess.run(
                ["git", "merge-base", "--all", from_ref, to_ref],
                cwd=root,
                capture_output=True,
                text=True,
                check=False,
            )
            if bases.returncode == 0 and len(bases.stdout.splitlines()) > 1:
                print(
                    f"Could not inspect git renames: multiple merge bases for {from_ref}...{to_ref}",
                    file=sys.stderr,
                )
                return 1
            if bases.returncode == 1:
                # No merge base. In a shallow clone the histories can share no
                # reachable commit even when `from` is an ancestor of `to` (CI
                # push checks fetch both ends with minimal depth), and the
                # three-dot diff would then fail every such push, moved doc or
                # not. Two dots give the same result when `from` is an
                # ancestor, so fall back to them there; unrelated histories in
                # a full clone still fail closed.
                shallow = subprocess.run(
                    ["git", "rev-parse", "--is-shallow-repository"],
                    cwd=root,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if shallow.returncode == 0 and shallow.stdout.strip() == "true":
                    diff_range = [f"{from_ref}..{to_ref}"]
        changes = subprocess.run(
            ["git", "diff", "--name-status", "-z", "-M", "--diff-filter=R", *diff_range],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.split("\0")
    except subprocess.CalledProcessError as error:
        print(f"Could not inspect git renames: {error.stderr.strip() or error}", file=sys.stderr)
        return 1
    except OSError as error:
        print(f"Could not inspect git renames: {error}", file=sys.stderr)
        return 1

    missing = False
    for old_name, new_name in zip(changes[1::3], changes[2::3]):
        old_path = Path(old_name)
        docs_root = get_docs_root(old_path)
        if docs_root is None:
            continue
        old_url = old_path.relative_to(docs_root).as_posix()
        if docs_root.parts[0] == "providers":
            # A provider keeps its package, and so its published URLs, when it is deprecated.
            deprecated_docs_root = Path("deprecated-providers", *docs_root.parts[1:])
            tree = to_ref if from_ref else None
            if get_redirects_entry_state(root, tree, deprecated_docs_root / old_url)[0] == "blob":
                continue
            if get_redirects_entry_state(root, tree, deprecated_docs_root / "redirects.txt")[0] != "missing":
                docs_root = deprecated_docs_root
        redirects = docs_root / "redirects.txt"
        if " " in old_url:
            print(f"{old_name}: filenames with spaces cannot be represented in {redirects}")
            missing = True
            continue
        state, detail = get_redirects_entry_state(root, to_ref if from_ref else None, redirects)
        if state == "missing":
            print(f"Missing redirect for {old_name} -> {new_name} in {redirects} (source: {old_url})")
            missing = True
            continue
        if state == "unreadable":
            print(f"Could not read {redirects}: {detail}", file=sys.stderr)
            return 1
        object_spec = f"{to_ref if from_ref else ''}:{redirects.as_posix()}"
        result = subprocess.run(
            ["git", "show", object_spec],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        # `git show` writes its errors to stderr, so its stdout is empty, or
        # only partial, on failure; a failed read of the file fails the hook.
        if result.returncode:
            reason = f"git show exited with {result.returncode}"
            if result.stderr.strip():
                reason += f": {result.stderr.strip()}"
            print(f"Could not read {redirects}: {reason}", file=sys.stderr)
            return 1
        targets: dict[str, str] = {}
        for line in result.stdout.splitlines():
            if line.strip() and not line.startswith("#"):
                source, separator, target = line.split(" #", 1)[0].rstrip().partition(" ")
                targets[source] = target if separator else ""
        if not targets.get(old_url, "").strip():
            print(f"Missing redirect for {old_name} -> {new_name} in {redirects} (source: {old_url})")
            missing = True
    return int(missing)


if __name__ == "__main__":
    sys.exit(main())

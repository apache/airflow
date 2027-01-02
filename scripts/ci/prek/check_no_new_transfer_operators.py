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
"""Reject new provider transfer operators that define their own execute.

Run `prek run check-no-new-transfer-operators --all-files` to check the full
tree. Stage new Python files first. For a retired implementation, remove its
path::class entry from known_transfer_operators.txt and stage both changes.
For renames and rollbacks, put the marker documented in that list directly
above the new entry. The hook compares Python syntax without source locations.
If an entry retires before the hook is first committed, prefix it with
`# Retired before installation: ` to preserve the verified inventory.
In shallow checkouts, supply a trusted comparison ref with `prek --from-ref`
or fetch the full history.

The check follows statically named bases and imports in repository sources.
Dynamic bases and transfer logic outside these execute definitions need review.
"""

from __future__ import annotations

import ast
import hashlib
import importlib.util
import os
import re
import subprocess
from collections.abc import Iterator
from pathlib import Path
from tokenize import open as open_source
from typing import TypeGuard

from common_prek_utils import AIRFLOW_ROOT_PATH

HOOK = "scripts/ci/prek/check_no_new_transfer_operators.py"
ALLOWLIST = "scripts/ci/prek/known_transfer_operators.txt"
BOOTSTRAP_RETIREMENT = "# Retired before installation: "
AIP = (
    "https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/467436039/"
    "AIP-132+One+transfer+operator+on+hook+contracts"
)
ISSUE = "https://github.com/apache/airflow/issues/78297"

BOOTSTRAP_DIGEST = "114df0c7300bbdd4ef1240096bad0b0b58e9c0c1a65e9cb73ee7df1c9843035a"
SOURCE = re.compile(
    r"(?:providers/[^/]+(?:/[^/]+)*|airflow-core|task-sdk)/src/(airflow/(?:[^/]+/)*[^/]+)\.py"
)
OPERATOR_ROOTS = {
    "airflow.models.BaseOperator",
    "airflow.models.baseoperator.BaseOperator",
    "airflow.sdk.BaseOperator",
    "airflow.sdk.bases.operator.BaseOperator",
    "airflow.providers.common.compat.sdk.BaseOperator",
}


def run_git(root: Path, *args: str) -> str:
    result = subprocess.run(["git", *args], cwd=root, capture_output=True, encoding="utf-8", check=False)
    if result.returncode:
        raise ValueError(f"git {' '.join(args)} failed. {result.stderr.strip()}")
    return result.stdout


def get_module_path(path: str) -> str | None:
    match = SOURCE.fullmatch(path)
    return match[1].replace("/", ".").removesuffix(".__init__") if match else None


def is_transfer_module(path: str) -> bool:
    return path.startswith("providers/") and "/transfers/" in path.partition("/src/")[2]


def get_bound_nodes(node: ast.AST) -> Iterator[ast.AST]:
    for child in ast.iter_child_nodes(node):
        if isinstance(child, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            yield child
        elif isinstance(child, (ast.stmt, ast.ExceptHandler, ast.match_case)):
            yield child
            yield from get_bound_nodes(child)


def get_references(node: ast.expr, names: dict[str, set[str]], module: str) -> set[str]:
    if isinstance(node, ast.Name):
        return names.get(node.id, {f"{module}.{node.id}"})
    if isinstance(node, ast.Attribute):
        return {f"{parent}.{node.attr}" for parent in get_references(node.value, names, module)}
    if isinstance(node, ast.Subscript):
        return get_references(node.value, names, module)
    return set()


def defines_execute(member: ast.AST) -> TypeGuard[ast.stmt]:
    if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return member.name == "execute"
    if isinstance(member, (ast.Assign, ast.AnnAssign)) and member.value is not None:
        targets = member.targets if isinstance(member, ast.Assign) else [member.target]
        return any(isinstance(target, ast.Name) and target.id == "execute" for target in targets)
    return False


class OperatorFinder:
    def __init__(self, root: Path):
        self.root = root
        self.modules = {
            module: path
            for path in run_git(root, "ls-files", "-z", "--", "providers", "airflow-core", "task-sdk").split(
                "\0"
            )
            if (module := get_module_path(path)) and (root / path).is_file()
        }
        self.names: dict[str, set[str]] = {}
        self.bases: dict[str, set[str]] = {}
        self.methods: dict[str, int] = {}
        self.loaded: set[str] = set()
        self.classes: dict[str, tuple[str, int]] = {}
        self.results: dict[str, bool] = {}

    def load_module(self, module: str) -> None:
        if module in self.loaded or module not in self.modules:
            return
        self.loaded.add(module)
        path = self.modules[module]
        with open_source(self.root / path) as source:
            tree = ast.parse(source.read(), filename=path)
        names: dict[str, set[str]] = {}
        package = module if path.endswith("/__init__.py") else module.rpartition(".")[0]
        for node in get_bound_nodes(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top_level = alias.name.split(".")[0]
                    names.setdefault(alias.asname or top_level, set()).add(
                        alias.name if alias.asname else top_level
                    )
            elif isinstance(node, ast.ImportFrom):
                imported = node.module or ""
                if node.level:
                    imported = importlib.util.resolve_name("." * node.level + imported, package)
                for alias in node.names:
                    names.setdefault(alias.asname or alias.name, set()).add(f"{imported}.{alias.name}")
            elif isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
                if references := get_references(node.value, names, module):
                    targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                    for target in targets:
                        if isinstance(target, ast.Name):
                            names[target.id] = references
            elif isinstance(node, ast.ClassDef):
                identity = f"{module}.{node.name}"
                self.bases[identity] = set().union(
                    *(get_references(base, names, module) for base in node.bases)
                )
                names.pop(node.name, None)
                self.classes[identity] = (f"{path}::{node.name}", node.lineno)
                for member in get_bound_nodes(node):
                    if defines_execute(member):
                        self.methods[identity] = member.lineno
        self.names.update({f"{module}.{name}": target for name, target in names.items()})

    def get_targets(self, identity: str) -> set[str]:
        module, _, name = identity.rpartition(".")
        self.load_module(module)
        if module not in self.modules and module:
            owner, _, attribute = module.rpartition(".")
            self.load_module(owner)
            return {f"{target}.{name}" for target in self.names.get(f"{owner}.{attribute}", ())}
        return self.names.get(identity, self.bases.get(identity, set()))

    def is_operator(self, identity: str, seen: frozenset[str] = frozenset()) -> bool:
        if identity in OPERATOR_ROOTS:
            return True
        if identity in seen:
            return False
        if identity not in self.results:
            self.results[identity] = any(
                self.is_operator(target, seen | {identity}) for target in self.get_targets(identity)
            )
        return self.results[identity]

    def find_mixin(self, identity: str, seen: frozenset[str] = frozenset()) -> str | None:
        if identity in OPERATOR_ROOTS or identity in seen:
            return None
        targets = self.get_targets(identity)
        if identity in self.methods:
            return None if self.is_operator(identity) else identity
        for target in sorted(targets):
            if mixin := self.find_mixin(target, seen | {identity}):
                return mixin
        return None

    def find_implementations(self) -> tuple[dict[str, int], dict[str, tuple[int, str]]]:
        for module, path in self.modules.items():
            if is_transfer_module(path):
                self.load_module(module)
        implementations = {}
        mixins = {}
        for identity, (location, line) in list(self.classes.items()):
            if not is_transfer_module(location) or not self.is_operator(identity):
                continue
            if identity in self.methods:
                implementations[location] = self.methods[identity]
            elif mixin := self.find_mixin(identity):
                mixins[location] = (line, mixin)
        return implementations, mixins


def read_allowlist(contents: str, location: str) -> set[str]:
    entries = [line for line in contents.splitlines() if line and not line.startswith("#")]
    for entry in entries:
        path, separator, name = entry.partition("::")
        if not (separator and name.isidentifier() and get_module_path(path) and is_transfer_module(path)):
            raise ValueError(f"Invalid exception in {location}: {entry!r}. Expected provider path::class.")
    if entries != sorted(set(entries)):
        raise ValueError(f"Sort the entries in {location} and remove any duplicates.")
    return set(entries)


def get_bootstrap_digest(entries: set[str], contents: str) -> str:
    entries = entries | {
        line.removeprefix(BOOTSTRAP_RETIREMENT)
        for line in contents.splitlines()
        if line.startswith(BOOTSTRAP_RETIREMENT)
    }
    return hashlib.sha256("\n".join(sorted(entries)).encode()).hexdigest()


def has_complete_first_parent_history(root: Path, ref: str) -> bool:
    oldest = run_git(root, "rev-list", "--first-parent", "--max-parents=0", ref).strip()
    header = run_git(root, "cat-file", "commit", oldest).partition("\n\n")[0]
    return "\nparent " not in header


def get_previous_allowlists(root: Path) -> Iterator[tuple[str, str, set[str]]]:
    head = run_git(root, "rev-parse", "HEAD").strip()
    shallow = run_git(
        root, "rev-parse", "--is-shallow-repository"
    ).strip() == "true" and not has_complete_first_parent_history(root, head)
    if from_ref := os.environ.get("PRE_COMMIT_FROM_REF"):
        base = run_git(root, "merge-base", "HEAD", from_ref).strip()
    elif push_base := os.environ.get("PUSH_BASE_COMMIT"):
        base = run_git(root, "rev-parse", "--verify", f"{push_base}^{{commit}}").strip()
    elif shallow:
        raise ValueError("A shallow checkout requires a trusted comparison ref.")
    else:
        base = head

    history = (
        []
        if shallow
        else run_git(root, "log", "--first-parent", "--format=%H", head, "--", HOOK, ALLOWLIST).splitlines()
    )

    # Replay first-parent changes in order so an authorized return survives later commits.
    revisions = [*reversed(history), head] if history else [base, head]
    for revision in dict.fromkeys(revisions):
        paths = run_git(root, "ls-tree", "--name-only", revision, "--", HOOK, ALLOWLIST).splitlines()
        if ALLOWLIST in paths:
            location = f"{revision}:{ALLOWLIST}"
            contents = run_git(root, "show", location)
            entries = read_allowlist(contents, location)
            if (
                history
                and revision == history[-1]
                and get_bootstrap_digest(entries, contents) != BOOTSTRAP_DIGEST
            ):
                raise ValueError(f"The first committed exception list at {location} differs from AIP-132.")
            yield revision, contents, entries
        elif (
            revision in history
            or HOOK in paths
            or (
                revision == base
                and (
                    shallow
                    or run_git(
                        root, "log", "--first-parent", "-1", "--format=%H", revision, "--", HOOK, ALLOWLIST
                    )
                )
            )
        ):
            raise ValueError(f"No verifiable exception list at {revision}.")


def get_implementation(root: Path, revision: str, entry: str, *, whole_class: bool = False) -> str | None:
    path, _, name = entry.partition("::")
    if revision and not run_git(root, "ls-tree", "--name-only", revision, "--", path):
        return None
    source = (
        run_git(root, "show", f"{revision}:{path}") if revision else (root / path).read_text(encoding="utf-8")
    )
    definitions = [
        ast.dump(node if whole_class else member)
        for node in get_bound_nodes(ast.parse(source, filename=path))
        if isinstance(node, ast.ClassDef) and node.name == name
        for member in get_bound_nodes(node)
        if defines_execute(member)
    ]
    if len(definitions) > 1:
        raise ValueError(f"Ambiguous execute for {entry} at {revision or 'working tree'}.")
    return next(iter(definitions), None)


def find_invalid_additions(root: Path, contents: str, allowed: set[str]) -> set[str]:
    previous: set[str] | None = None
    retired: dict[str, str] = {}
    invalid: set[str] = set()
    for revision, text, entries in [*get_previous_allowlists(root), ("", contents, allowed)]:
        if previous is None:
            if not revision and get_bootstrap_digest(entries, text) != BOOTSTRAP_DIGEST:
                raise ValueError(
                    f"First installation requires the verified AIP-132 exceptions in {ALLOWLIST}."
                )
            previous = entries
            continue

        before = f"{revision}^" if revision else "HEAD"
        removed = previous - entries - invalid
        invalid.intersection_update(entries)
        lines = text.splitlines()
        markers = {
            entry: marker for marker, entry in zip(lines, lines[1:], strict=False) if marker.startswith("# ")
        }
        for entry in sorted(entries - previous):
            marker = markers.get(entry, "")
            old = marker.removeprefix("# Renamed from ")
            migration = retired.pop(entry, None)
            if old in removed:
                original = get_implementation(root, before, old)
                if original and original == get_implementation(root, revision, entry):
                    removed.remove(old)
                    continue
            rollback = re.fullmatch(r"# Revert #([1-9]\d*), remigrate #([1-9]\d*)", marker)
            if migration and rollback and rollback[1] != rollback[2]:
                subject = run_git(root, "show", "-s", "--format=%s", migration).strip()
                original = get_implementation(root, f"{migration}^", entry, whole_class=True)
                if (
                    subject.endswith(f"(#{rollback[1]})")
                    and get_implementation(root, before, entry) is None
                    and original is not None
                    and original == get_implementation(root, revision, entry, whole_class=True)
                ):
                    continue
            invalid.add(entry)
        if revision:
            retired.update(dict.fromkeys(removed, revision))
        previous = entries
    return invalid


def check(root: Path) -> int:
    contents = (root / ALLOWLIST).read_text(encoding="utf-8")
    allowed = read_allowlist(contents, ALLOWLIST)
    restored = find_invalid_additions(root, contents, allowed)
    implementations, mixins = OperatorFinder(root).find_implementations()
    for entry, (line, mixin) in sorted(mixins.items()):
        path, _, name = entry.partition("::")
        print(f"{path}:{line}: {name} inherits execute from non-operator {mixin}.")
    rejected = (implementations.keys() - allowed) | (implementations.keys() & restored)
    for entry in sorted(rejected):
        path, _, name = entry.partition("::")
        print(f"{path}:{implementations[entry]}: {name} defines its own execute.")
    if restored:
        print(
            "For reverts or renames, prefer a wrapper. For unchanged code, put one of these above the entry:"
        )
        print("# Renamed from old/path.py::OldClass")
        print("# Revert #123, remigrate #456")
        print("Use the migration PR and follow-up issue numbers. Rollbacks require committer approval.")
        print(f"Remove new or retired exceptions from {ALLOWLIST}:")
        for entry in sorted(restored):
            print(f"  {entry}")
    stale = allowed - implementations.keys()
    if stale:
        print(f"Remove exceptions without a local execute from {ALLOWLIST}:")
        for entry in sorted(stale):
            print(f"  {entry}")
    if rejected or mixins:
        print("AIP-132 moves transfers to shared hook contracts.")
        print(
            "Reuse a shared transfer operator or inherit its execute method. Only operators may supply execute."
        )
        print(AIP)
        print(ISSUE)
    return int(bool(rejected or restored or stale or mixins))


def main() -> int:
    try:
        return check(AIRFLOW_ROOT_PATH)
    except (OSError, ValueError, SyntaxError, ImportError) as error:
        print(f"Cannot check provider transfers. {error}")
        print(f"Check the source and {ALLOWLIST}. Fetch the comparison history if it is missing.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python
#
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
from __future__ import annotations

import argparse
import ast
import sys
from pathlib import Path

from common_prek_utils import console


def _is_type_checking_guard(node: ast.If) -> bool:
    """Check if an If node is a ``TYPE_CHECKING`` guard."""
    test = node.test
    if isinstance(test, ast.Name) and test.id == "TYPE_CHECKING":
        return True
    if isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING":
        return True
    return False


def _collect_type_checking_node_ids(tree: ast.AST) -> set[int]:
    """Return the ``id()`` of every AST node nested inside an ``if TYPE_CHECKING`` block."""
    guarded: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.If) and _is_type_checking_guard(node):
            for statement in node.body:
                guarded.update(id(child) for child in ast.walk(statement))
    return guarded


def _is_prohibited_module(module: str) -> bool:
    return module.startswith("airflow.") and not module.startswith("airflow._shared")


def _collect_import_functions(tree: ast.AST, type_checking_ids: set[int]) -> set[str]:
    """Collect unambiguous source-level names for the standard dynamic import functions."""
    functions = {"__import__"}
    importers = {"builtins": "__import__", "importlib": "import_module"}
    other_bindings: set[str] = set()
    for node in ast.walk(tree):
        if id(node) in type_checking_ids:
            continue
        if isinstance(node, ast.Import):
            for alias in node.names:
                module = alias.name if alias.asname else alias.name.partition(".")[0]
                name = alias.asname or module
                if module in importers:
                    functions.add(f"{name}.{importers[module]}")
                else:
                    other_bindings.add(name)
        elif isinstance(node, ast.ImportFrom):
            importer = importers.get(node.module or "") if node.level == 0 else None
            for alias in node.names:
                name = alias.asname or alias.name
                if alias.name == importer:
                    functions.add(name)
                else:
                    other_bindings.add(name)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            other_bindings.add(node.id)
        elif isinstance(node, ast.arg):
            other_bindings.add(node.arg)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            other_bindings.add(node.name)

    # Without scope analysis, prefer skipping a name that could refer to another binding.
    return {name for name in functions if name.partition(".")[0] not in other_bindings}


def _literal_import_target(node: ast.Call, import_functions: set[str]) -> str | None:
    """Read a literal module name without evaluating the call or its arguments."""
    match node.func:
        case ast.Name(id=name):
            func = name
        case ast.Attribute(value=ast.Name(id=module), attr=name):
            func = f"{module}.{name}"
        case _:
            return None
    if func not in import_functions:
        return None

    target = node.args[0] if node.args else next((kw.value for kw in node.keywords if kw.arg == "name"), None)
    if isinstance(target, ast.Constant) and isinstance(target.value, str):
        return target.value
    return None


def check_file_for_prohibited_imports(file_path: Path) -> list[tuple[int, str]]:
    """Check runtime imports, including dynamic calls with literal module names."""
    try:
        source = file_path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(file_path))
    except (OSError, UnicodeDecodeError, SyntaxError):
        return []

    type_checking_ids = _collect_type_checking_node_ids(tree)
    import_functions = _collect_import_functions(tree, type_checking_ids)
    violations = []

    for node in ast.walk(tree):
        if id(node) in type_checking_ids:
            continue
        if isinstance(node, ast.ImportFrom):
            if node.module and _is_prohibited_module(node.module):
                import_names = ", ".join(alias.name for alias in node.names)
                violations.append((node.lineno, f"from {node.module} import {import_names}"))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if _is_prohibited_module(alias.name):
                    statement = f"import {alias.name}"
                    if alias.asname:
                        statement += f" as {alias.asname}"
                    violations.append((node.lineno, statement))
        elif isinstance(node, ast.Call):
            target = _literal_import_target(node, import_functions)
            if target and _is_prohibited_module(target):
                violations.append((node.lineno, ast.unparse(node)))

    return violations


def main():
    parser = argparse.ArgumentParser(description="Check for airflow imports in shared library files")
    parser.add_argument("files", nargs="*", help="Files to check")
    args = parser.parse_args()

    if not args.files:
        return

    total_violations = 0

    for file_path in [Path(f) for f in args.files]:
        violations = check_file_for_prohibited_imports(file_path)
        if violations:
            console.print(f"[red]{file_path}[/red]:")
            for line_num, statement in violations:
                console.print(f"  [yellow]Line {line_num}[/yellow]: {statement}")
            total_violations += len(violations)

    if total_violations:
        console.print()
        console.print(f"[red]Found {total_violations} prohibited import(s) in shared library files[/red]")
        console.print("[yellow]Shared libraries must not import from airflow-core or task sdk[/yellow]")
        sys.exit(1)


if __name__ == "__main__":
    main()
    sys.exit(0)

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

"""Check that tests use explicit timezone-aware time-machine travel values.

Pre-existing timezone-naive values are tracked in
``generated/known_time_machine_travel.txt`` so that this hook prevents new
violations without requiring an unrelated repository-wide cleanup.
"""

from __future__ import annotations

import argparse
import ast
import subprocess
import sys
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path

from common_prek_utils import AIRFLOW_ROOT_PATH, AllowlistManager, console

REPO_ROOT = AIRFLOW_ROOT_PATH
ALLOWLIST_PATH = REPO_ROOT / "generated" / "known_time_machine_travel.txt"
CHECKER_PATH = Path(__file__).resolve()
_EXCLUDED_DIRS = frozenset({".build", ".git", ".venv", "build", "dist", "node_modules", "site-packages"})
_DATETIME_FUNCTION_MODES = {
    "datetime": "tzinfo",
    "datetime.datetime": "tzinfo",
    "timezone.datetime": "tzinfo",
    "pendulum.datetime": "tz",
    "pendulum.DateTime": "tzinfo",
    "datetime.now": "datetime_now",
    "datetime.datetime.now": "datetime_now",
    "pendulum.now": "pendulum_now",
    "pendulum.parse": "pendulum_parse",
}


def _get_attribute_name(node: ast.expr) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = _get_attribute_name(node.value)
        return f"{parent}.{node.attr}" if parent else node.attr
    return None


def _is_none_literal(node: ast.expr) -> bool:
    return isinstance(node, ast.Constant) and node.value is None


def _has_timezone_keyword(node: ast.Call, keyword_name: str) -> bool:
    return any(
        keyword.arg == keyword_name and keyword.value is not None and not _is_none_literal(keyword.value)
        for keyword in node.keywords
    )


def _get_datetime_function_names(tree: ast.Module) -> dict[str, str]:
    function_names = dict(_DATETIME_FUNCTION_MODES)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name in {"datetime", "pendulum"}:
                    module_name = alias.asname or alias.name
                    datetime_name = f"{module_name}.datetime"
                    function_names[datetime_name] = "tz" if alias.name == "pendulum" else "tzinfo"
                    if alias.name == "datetime":
                        function_names[f"{datetime_name}.now"] = "datetime_now"
                    else:
                        function_names[f"{module_name}.DateTime"] = "tzinfo"
                        function_names[f"{module_name}.now"] = "pendulum_now"
                        function_names[f"{module_name}.parse"] = "pendulum_parse"
                elif alias.name in {"airflow._shared.timezones.timezone", "airflow.utils.timezone"}:
                    module_name = alias.asname or alias.name.rsplit(".", 1)[-1]
                    function_names[f"{module_name}.datetime"] = "airflow_datetime"
                    function_names[f"{module_name}.utcnow"] = "always_aware"
        elif isinstance(node, ast.ImportFrom):
            if node.module in {"datetime", "pendulum"}:
                for alias in node.names:
                    if alias.name in {"datetime", "DateTime"}:
                        name = alias.asname or alias.name
                        function_names[name] = (
                            "tz" if node.module == "pendulum" and alias.name == "datetime" else "tzinfo"
                        )
                        if node.module == "datetime" and alias.name == "datetime":
                            function_names[f"{name}.now"] = "datetime_now"
                    elif node.module == "pendulum":
                        name = alias.asname or alias.name
                        if alias.name == "now":
                            function_names[name] = "pendulum_now"
                        elif alias.name == "parse":
                            function_names[name] = "pendulum_parse"
            elif node.module in {"airflow._shared.timezones", "airflow.utils"}:
                for alias in node.names:
                    if alias.name == "timezone":
                        name = alias.asname or alias.name
                        function_names[f"{name}.datetime"] = "airflow_datetime"
                        function_names[f"{name}.utcnow"] = "always_aware"
    return function_names


def _is_timezone_aware_datetime_call(node: ast.Call, function_names: dict[str, str]) -> bool:
    function_name = _get_attribute_name(node.func)
    if function_name is None:
        return False
    mode = function_names.get(function_name)
    if mode in {"tzinfo", "tz", "airflow_datetime"}:
        if len(node.args) > 7:
            return not _is_none_literal(node.args[7])
        if mode == "airflow_datetime" and not any(keyword.arg == "tzinfo" for keyword in node.keywords):
            return True
        return _has_timezone_keyword(node, mode)
    if mode == "always_aware":
        return True
    if mode == "datetime_now":
        return bool(node.args and not _is_none_literal(node.args[0])) or _has_timezone_keyword(node, "tzinfo")
    if mode == "pendulum_now":
        return bool(node.args and not _is_none_literal(node.args[0])) or _has_timezone_keyword(node, "tz")
    if mode == "pendulum_parse":
        return (len(node.args) > 1 and not _is_none_literal(node.args[1])) or _has_timezone_keyword(
            node, "tz"
        )
    return False


def _is_timezone_aware_datetime_expression(
    node: ast.expr,
    function_names: dict[str, str],
) -> bool:
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "replace":
        return _has_timezone_keyword(node, "tzinfo")
    if isinstance(node, ast.Call):
        return _is_timezone_aware_datetime_call(node, function_names)
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Sub)):
        return _is_timezone_aware_datetime_expression(
            node.left, function_names
        ) or _is_timezone_aware_datetime_expression(node.right, function_names)
    return False


def _is_timezone_aware_string(value: str) -> bool:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None


def _is_valid_time_travel_value(node: ast.expr, function_names: dict[str, str]) -> bool:
    return (
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and _is_timezone_aware_string(node.value)
    ) or _is_timezone_aware_datetime_expression(node, function_names)


def _get_time_travel_names(tree: ast.Module) -> tuple[set[str], set[str]]:
    module_names = {"time_machine"}
    travel_names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "time_machine":
                    module_names.add(alias.asname or alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module == "time_machine":
            for alias in node.names:
                if alias.name == "travel":
                    travel_names.add(alias.asname or alias.name)
    return module_names, travel_names


def _is_time_travel_call(node: ast.Call, module_names: set[str], travel_names: set[str]) -> bool:
    function = node.func
    if isinstance(function, ast.Name):
        return function.id in travel_names
    return (
        isinstance(function, ast.Attribute)
        and function.attr == "travel"
        and isinstance(function.value, ast.Name)
        and function.value.id in module_names
    )


def _iter_invalid_time_travel_calls(source: str) -> Iterable[ast.Call]:
    tree = ast.parse(source)
    module_names, travel_names = _get_time_travel_names(tree)
    datetime_function_names = _get_datetime_function_names(tree)
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not _is_time_travel_call(node, module_names, travel_names):
            continue
        if not node.args:
            yield node
            continue

        if not _is_valid_time_travel_value(node.args[0], datetime_function_names):
            yield node


def find_invalid_time_travel_lines(source: str) -> list[int]:
    """Return line numbers containing timezone-naive time-machine travel values."""
    return [node.lineno for node in _iter_invalid_time_travel_calls(source)]


def _iter_test_files() -> Iterable[Path]:
    for path in REPO_ROOT.rglob("*.py"):
        directories = path.relative_to(REPO_ROOT).parts[:-1]
        if "tests" in directories and _EXCLUDED_DIRS.isdisjoint(directories):
            yield path.resolve()


def _should_scan_all_files(files: Iterable[Path]) -> bool:
    full_scan_triggers = {ALLOWLIST_PATH.resolve(), CHECKER_PATH}
    return any(path.resolve() in full_scan_triggers for path in files)


def _get_baseline_allowlist(manager: TimeMachineTravelAllowlistManager) -> dict[str, int] | None:
    relative_path = manager.allowlist_file.relative_to(REPO_ROOT).as_posix()
    result = subprocess.run(
        ["git", "show", f"HEAD:{relative_path}"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    return manager.parse(result.stdout) if result.returncode == 0 else None


def _find_increased_allowlist_entries(
    current: dict[str, int], baseline: dict[str, int]
) -> list[tuple[str, int, int]]:
    return [
        (path, old_count, new_count)
        for path, new_count in current.items()
        if new_count > (old_count := baseline.get(path, 0))
    ]


class TimeMachineTravelAllowlistManager(AllowlistManager):
    def __init__(self, allowlist_file: Path = ALLOWLIST_PATH) -> None:
        super().__init__(allowlist_file, repo_root=REPO_ROOT)

    def iter_files(self) -> Iterable[Path]:
        return _iter_test_files()

    def check(self, files: list[Path], allowlist: dict[str, int]) -> int:
        try:
            return super().check(files, allowlist)
        except (OSError, SyntaxError) as error:
            console.print(
                f"[red]Cannot check[/red] [cyan]{error.filename}[/cyan]: {error}. "
                "Fix it and re-run; the allowlist was not changed."
            )
            return 1

    def count_occurrences(self, path: Path) -> int:
        return len(find_invalid_time_travel_lines(path.read_text(encoding="utf-8")))

    def violation_panel_text(self) -> str:
        return (
            "New [bold]invalid time_machine.travel() value[/bold] detected.\n"
            "Use a timezone-aware value, for example:\n\n"
            '  [cyan]time_machine.travel("2026-01-01 00:00:00+00:00")[/cyan]\n\n'
            "If this usage is intentional and pre-existing, regenerate the allowlist with:\n\n"
            "  [cyan]uv run ./scripts/ci/prek/check_time_machine_travel.py --generate[/cyan]"
        )

    def format_violation_details(self, path: Path) -> list[str]:
        return [
            f"      [dim]L{line}[/dim] time_machine.travel(...)"
            for line in find_invalid_time_travel_lines(path.read_text(encoding="utf-8"))
        ]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Prevent new timezone-naive time_machine.travel values in tests."
    )
    parser.add_argument("files", nargs="*", metavar="FILE", help="Files to check (provided by prek)")
    parser.add_argument(
        "--all-files", action="store_true", help="Check every Python file in a tests directory"
    )
    parser.add_argument(
        "--cleanup", action="store_true", help="Remove stale entries from the allowlist and exit"
    )
    parser.add_argument(
        "--generate", action="store_true", help="Regenerate the allowlist from the current codebase and exit"
    )
    args = parser.parse_args()

    manager = TimeMachineTravelAllowlistManager()
    if args.generate:
        return manager.generate()
    if args.cleanup:
        return manager.cleanup()

    allowlist = manager.load()
    baseline_allowlist = _get_baseline_allowlist(manager)
    increased_entries = (
        _find_increased_allowlist_entries(allowlist, baseline_allowlist)
        if baseline_allowlist is not None
        else []
    )
    if increased_entries:
        if console:
            console.print(
                "[red]Allowlist entries may only decrease during normal checks. "
                "Regenerate explicitly with --generate.[/red]"
            )
            for path, old_count, new_count in increased_entries:
                console.print(f"  [cyan]{path}[/cyan]  {old_count} → {new_count}")
        return 1

    if args.all_files:
        return manager.check(list(manager.iter_files()), allowlist)
    if not args.files:
        console.print("[yellow]No files provided. Use --all-files to scan the whole repo.[/yellow]")
        return 0

    files = [Path(filename).resolve() for filename in args.files]
    if _should_scan_all_files(files):
        files = list(manager.iter_files())
    return manager.check(files, allowlist)


if __name__ == "__main__":
    sys.exit(main())

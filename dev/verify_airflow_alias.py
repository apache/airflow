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
# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
"""
Release smoke test of the ``airflow`` distribution: the first run of a new user.

Starting from an environment that has nothing but ``uv``, it runs ``uvx airflow bootstrap demo``, then
``uv run pipeline.py`` inside the generated project and checks that:

* ``uvx`` does not warn that the ``airflow`` command is supplied by a dependency (it is, if the ``airflow``
  distribution does not declare the command itself),
* the Dag of the demo prints ``total: 12``,
* ``uv run pipeline.py --task total`` adds a try of ``total`` to the same Dag run and leaves the tries of
  the tasks upstream of it alone. The tries are read from the run database in ``.airflow/``, not from logs.

Two ways to choose where the packages come from:

* ``--find-links DIR`` (repeatable): the wheels in these directories are used, the rest comes from PyPI -
  ``--no-index`` makes ``DIR`` the only source, which needs every dependency to be there. Use it for a
  release candidate (``dev/README_RELEASE_AIRFLOW.md``) and in ``airflow-alias/tests``.
* ``--pypi --version X.Y.Z``: everything comes from PyPI. This is the check after the release is published;
  it fails until the ``airflow`` distribution is available there.

With ``--no-index``, the wheels of the directories are all there is, and they only cover one platform and
one Python. ``uv run`` locks a project for every platform and Python it supports, so the demo project is
narrowed to the platform and Python of the machine (``requires-python`` and ``[tool.uv] environments`` in
its ``pyproject.toml``) before it runs. Runs against PyPI leave the project as it is.

Nothing is installed outside of a temporary directory, which holds uv's cache, tools and the demo project.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

DEMO_TOTAL_LINE = "total: 12"
# What uv says when the command is only available through a dependency of the tool's package.
DEPENDENCY_WARNING = "is not provided by package"
UPSTREAM_OF_TOTAL = ("numbers", "double")
# Settings of uv, pip, Python and Airflow on the machine are not inherited, because they decide what gets
# installed and what is imported (a `PYTHONPATH` at a checkout would test its sources). These
# only describe how to reach the network, which behind a proxy with its own certificates is needed.
KEPT_UV_SETTINGS = frozenset({"UV_NATIVE_TLS", "UV_SYSTEM_CERTS", "UV_HTTP_TIMEOUT"})
WHEEL_VERSION_PATTERN = re.compile(r"^airflow-(?P<version>[^-]+)-py3-none-any\.whl$")


class SmokeTestFailure(Exception):
    """A check of the smoke test did not hold."""


def run_uv(
    arguments: list[str], *, cwd: Path, env: dict[str, str], timeout: int = 1200
) -> subprocess.CompletedProcess[str]:
    command = ["uv", *arguments]
    print(f"\n$ {' '.join(command)}  (in {cwd})", flush=True)
    try:
        result = subprocess.run(
            command, cwd=cwd, env=env, text=True, capture_output=True, timeout=timeout, check=False
        )
    except subprocess.TimeoutExpired:
        raise SmokeTestFailure(f"`{' '.join(command)}` did not finish in {timeout} seconds") from None
    for stream in (result.stdout, result.stderr):
        if stream.strip():
            print(stream.rstrip(), flush=True)
    return result


def expect_success(result: subprocess.CompletedProcess[str], what: str) -> None:
    if result.returncode != 0:
        raise SmokeTestFailure(f"{what} failed with exit code {result.returncode}")


def find_alias_version(find_links: list[Path]) -> str:
    versions = {
        match["version"]
        for directory in find_links
        for wheel in directory.glob("airflow-*.whl")
        if (match := WHEEL_VERSION_PATTERN.match(wheel.name))
    }
    if len(versions) != 1:
        raise SmokeTestFailure(
            f"Expected exactly one version of the airflow alias wheel in {[str(d) for d in find_links]}, "
            f"found {sorted(versions)}. Pass --version to choose."
        )
    return versions.pop()


def is_prerelease(version: str) -> bool:
    return re.search(r"(?:a|b|rc)\d+|\.dev\d+", version.partition("+")[0]) is not None


def build_environment(work_dir: Path, args: argparse.Namespace) -> dict[str, str]:
    env = {
        name: value
        for name, value in os.environ.items()
        if name != "VIRTUAL_ENV"
        and (name in KEPT_UV_SETTINGS or not name.startswith(("UV_", "PIP_", "AIRFLOW", "PYTHON")))
    }
    env.update(
        {
            "UV_CACHE_DIR": str(work_dir / "uv-cache"),
            "UV_TOOL_DIR": str(work_dir / "uv-tools"),
            "UV_TOOL_BIN_DIR": str(work_dir / "uv-tool-bin"),
            "UV_NO_PROGRESS": "1",
            # No configuration file of the machine may bring an index back or change the resolution.
            "UV_NO_CONFIG": "1",
            "NO_COLOR": "1",
            # A Cadwyn deprecation warning would otherwise end up between the lines checked below.
            "PYTHONWARNINGS": "ignore::DeprecationWarning",
        }
    )
    if args.find_links:
        for directory in args.find_links:
            if "," in str(directory):
                raise SmokeTestFailure(f"A comma in {directory} cannot be passed to uv")
        env["UV_FIND_LINKS"] = ",".join(str(directory) for directory in args.find_links)
    if args.no_index:
        env["UV_PYTHON_DOWNLOADS"] = "never"
    if args.python:
        env["UV_PYTHON"] = args.python
    if is_prerelease(args.version):
        env["UV_PRERELEASE"] = "allow"
    return env


def read_tries(database: Path) -> tuple[dict[tuple[str, int], int], set[str]]:
    """Return the number of tries per task instance (task id and map index) and the Dag run ids."""
    if not database.exists():
        raise SmokeTestFailure(f"The run database {database} does not exist")
    connection = sqlite3.connect(database)
    try:
        connection.execute("PRAGMA query_only = ON")
        tries: dict[tuple[str, int], int] = {}
        for task_id, region_index, try_number in connection.execute(
            "SELECT task_id, region_index, MAX(try_number) FROM task_instance GROUP BY task_id, region_index"
        ):
            tries[(task_id, region_index)] = try_number
        run_ids = {row[0] for row in connection.execute("SELECT run_id FROM dag_run")}
    finally:
        connection.close()
    return tries, run_ids


def tries_of(tries: dict[tuple[str, int], int], task_ids: tuple[str, ...]) -> dict[tuple[str, int], int]:
    return {key: value for key, value in tries.items() if key[0] in task_ids}


def narrow_demo_to_this_machine(demo_dir: Path, env: dict[str, str], python: str | None) -> None:
    """Make the lock of the demo project cover the wheels of one platform and Python, as a directory does."""
    find = run_uv(["python", "find", "--no-project", *([python] if python else [])], cwd=demo_dir, env=env)
    expect_success(find, "uv python find")
    details = subprocess.run(
        [
            find.stdout.strip(),
            "-c",
            "import platform, sys; print(sys.version_info[0], sys.version_info[1], sys.platform, platform.machine())",
        ],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.split()
    major, minor, platform_name, machine = details
    pyproject = demo_dir / "pyproject.toml"
    text = pyproject.read_text()
    if "[tool.uv]" in text or not re.search(r'^requires-python = ".*"$', text, flags=re.MULTILINE):
        raise SmokeTestFailure(
            "The pyproject.toml of the demo has changed in a way this script does not expect"
        )
    text = re.sub(
        r'^requires-python = ".*"$', f'requires-python = "=={major}.{minor}.*"', text, flags=re.MULTILINE
    )
    text += f"\n[tool.uv]\nenvironments = [\"sys_platform == '{platform_name}' and platform_machine == '{machine}'\"]\n"
    pyproject.write_text(text)


def check_first_run(
    demo_dir: Path, env: dict[str, str], index_arguments: list[str]
) -> tuple[dict[tuple[str, int], int], set[str]]:
    result = run_uv(["run", *index_arguments, "pipeline.py"], cwd=demo_dir, env=env)
    expect_success(result, "uv run pipeline.py")
    if DEMO_TOTAL_LINE not in result.stdout:
        raise SmokeTestFailure(f"`uv run pipeline.py` did not print {DEMO_TOTAL_LINE!r}")
    tries, run_ids = read_tries(demo_dir / ".airflow" / "airflow.db")
    if len(run_ids) != 1:
        raise SmokeTestFailure(f"Expected one Dag run after the first run, found {sorted(run_ids)}")
    if tries.get(("total", -1)) != 1:
        raise SmokeTestFailure(f"Expected total to have run once, found tries {tries}")
    if not tries_of(tries, UPSTREAM_OF_TOTAL):
        raise SmokeTestFailure(f"No task instances of {UPSTREAM_OF_TOTAL} were recorded: {tries}")
    return tries, run_ids


def check_rerun_of_total(
    demo_dir: Path,
    env: dict[str, str],
    index_arguments: list[str],
    tries_before: dict[tuple[str, int], int],
    run_ids_before: set[str],
) -> None:
    result = run_uv(["run", *index_arguments, "pipeline.py", "--task", "total"], cwd=demo_dir, env=env)
    expect_success(result, "uv run pipeline.py --task total")
    tries_after, run_ids_after = read_tries(demo_dir / ".airflow" / "airflow.db")
    if run_ids_after != run_ids_before:
        raise SmokeTestFailure(
            f"The rerun did not stay in the Dag run {sorted(run_ids_before)}: now {sorted(run_ids_after)}"
        )
    if tries_after.get(("total", -1)) != tries_before[("total", -1)] + 1:
        raise SmokeTestFailure(
            f"Expected total to get one more try ({tries_before[('total', -1)]} -> "
            f"{tries_before[('total', -1)] + 1}), found {tries_after.get(('total', -1))}"
        )
    if tries_of(tries_after, UPSTREAM_OF_TOTAL) != tries_of(tries_before, UPSTREAM_OF_TOTAL):
        raise SmokeTestFailure(
            "The tries of the tasks upstream of total changed: "
            f"{tries_of(tries_before, UPSTREAM_OF_TOTAL)} -> {tries_of(tries_after, UPSTREAM_OF_TOTAL)}"
        )


def run_smoke_test(args: argparse.Namespace, work_dir: Path) -> None:
    env = build_environment(work_dir, args)
    project_dir = work_dir / "project"
    project_dir.mkdir()
    requirement = "airflow" if not is_prerelease(args.version) else f"airflow=={args.version}"
    # uv has no environment variable for this: every command that resolves packages gets the argument.
    index_arguments = ["--no-index"] if args.no_index else []

    result = run_uv(["tool", "run", *index_arguments, requirement, "version"], cwd=project_dir, env=env)
    expect_success(result, f"uvx {requirement} version")
    if DEPENDENCY_WARNING in result.stderr:
        raise SmokeTestFailure(
            "uvx reports that the airflow command comes from a dependency, so the `airflow` distribution "
            "does not declare it"
        )
    if result.stdout.strip().splitlines()[-1].strip() != args.version:
        raise SmokeTestFailure(f"Expected `airflow version` to print {args.version}, got {result.stdout!r}")

    result = run_uv(
        ["tool", "run", *index_arguments, requirement, "bootstrap", "demo"], cwd=project_dir, env=env
    )
    expect_success(result, f"uvx {requirement} bootstrap demo")
    if DEPENDENCY_WARNING in result.stderr:
        raise SmokeTestFailure("uvx reports that the airflow command comes from a dependency")
    demo_dir = project_dir / "demo"
    for name in ("pipeline.py", "pyproject.toml"):
        if not (demo_dir / name).exists():
            raise SmokeTestFailure(f"`airflow bootstrap demo` did not create demo/{name}")

    if args.no_index:
        narrow_demo_to_this_machine(demo_dir, env, args.python)
    tries_before, run_ids = check_first_run(demo_dir, env, index_arguments)
    check_rerun_of_total(demo_dir, env, index_arguments, tries_before, run_ids)


def parse_arguments(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--find-links",
        action="append",
        type=lambda value: Path(value).resolve(),
        default=[],
        metavar="DIR",
        help="directory with the wheels to install (repeatable); the rest comes from PyPI",
    )
    parser.add_argument(
        "--no-index",
        action="store_true",
        help="use only the --find-links directories, so that nothing can come from PyPI",
    )
    parser.add_argument(
        "--pypi",
        action="store_true",
        help="install everything from PyPI, as a user does after the release (needs --version)",
    )
    parser.add_argument("--version", help="version of the airflow distribution that must be used")
    parser.add_argument("--python", help="Python interpreter or version for uv to use")
    parser.add_argument("--keep", action="store_true", help="keep the temporary directory")
    args = parser.parse_args(argv)
    if args.pypi and (args.find_links or args.no_index):
        parser.error("--pypi cannot be combined with --find-links or --no-index")
    if args.pypi and not args.version:
        parser.error("--pypi needs --version, to check that the release that was published is the one used")
    if not args.pypi and not args.find_links:
        parser.error("give --find-links DIR, or --pypi --version X.Y.Z")
    if args.no_index and not args.find_links:
        parser.error("--no-index needs --find-links")
    for directory in args.find_links:
        if not directory.is_dir():
            parser.error(f"--find-links {directory} is not a directory")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_arguments(argv)
    if shutil.which("uv") is None:
        print("uv is not installed: https://docs.astral.sh/uv/", file=sys.stderr)
        return 2
    try:
        if not args.version:
            args.version = find_alias_version(args.find_links)
        work_dir = Path(tempfile.mkdtemp(prefix="airflow-alias-smoke-"))
        print(f"Smoke test of airflow=={args.version} in {work_dir}")
        try:
            run_smoke_test(args, work_dir)
        finally:
            if args.keep:
                print(f"Kept {work_dir}")
            else:
                shutil.rmtree(work_dir, ignore_errors=True)
    except SmokeTestFailure as error:
        print(f"\nFAILED: {error}", file=sys.stderr)
        return 1
    print(f"\nOK: uvx airflow bootstrap demo works with airflow=={args.version}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

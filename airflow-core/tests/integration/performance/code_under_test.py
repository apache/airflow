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
"""
The two sides of a comparison: the base checkout (``original_code``) and this checkout (``new_code``).

Each side is an environment for the subprocesses. The base side puts ``base_site`` on ``PYTHONPATH``; its
``sitecustomize.py`` swaps this checkout's source folders on ``sys.path`` for the base checkout's, so every
Airflow process, migration and Dag serialization of that test case runs the base code. The harness itself
always comes from this checkout.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

PERFORMANCE_DIR = Path(__file__).resolve().parent
REPO_ROOT = PERFORMANCE_DIR.parents[3]
# Under dev/, which breeze mounts; git cannot create it from inside breeze, where .git is not mounted.
DEFAULT_BASE_DIR = REPO_ROOT / "dev" / ".perf-base"
HARNESS_DB_SCRIPT = PERFORMANCE_DIR / "harness_db.py"
BASE_SITE_DIR = PERFORMANCE_DIR / "base_site"
CREATE_BASE_COMMANDS = """\
base="$(git merge-base HEAD main)"
if [ -e dev/.perf-base/.git ]; then
  git -C dev/.perf-base checkout --detach --force "$base" && git -C dev/.perf-base clean -fdqx
else
  git worktree add --detach dev/.perf-base "$base"
fi
"""


@dataclass(frozen=True)
class CodeUnderTest:
    """One side of the comparison: its test case name and the environment its processes run with."""

    name: str
    env: dict[str, str]
    source_root: Path

    def describe(self) -> str:
        """Where this side's processes import Airflow and the Celery provider from, and its newest migration; fails if not from ``source_root``."""
        imported_from = subprocess.run(
            [
                sys.executable,
                "-c",
                "import airflow, airflow.sdk, airflow.providers.celery as celery; "
                "print(airflow.__file__); print(airflow.sdk.__file__); print(celery.__file__)",
            ],
            check=True,
            # stderr passes through: when the side cannot import Airflow, its traceback is the only clue.
            stdout=subprocess.PIPE,
            text=True,
            env=self.env,
        ).stdout.splitlines()[-3:]
        # base_site/sitecustomize.py leaves sys.path alone when its entries do not start with this
        # checkout's path, and both sides would then run this checkout's code. The base checkout is
        # under dev/, so imports from there are outside new_code's source root too.
        outside = [
            path
            for path in imported_from
            if not Path(path).resolve().is_relative_to(self.source_root)
            or Path(path).resolve().is_relative_to(self.source_root / "dev")
        ]
        if outside:
            hint = (
                " The base checkout must have airflow-core/src, task-sdk/src and providers/celery/src."
                if self.name == "original_code"
                else ""
            )
            raise RuntimeError(
                f"{self.name} must import Airflow from {self.source_root}, but imports {outside}.{hint}"
            )
        versions = self.source_root / "airflow-core" / "src" / "airflow" / "migrations" / "versions"
        newest = max((path.name for path in versions.glob("0*.py")), default="none")
        return f"{self.name}: imports {' and '.join(imported_from)} (newest migration {newest})"


def find_base_checkout() -> Path:
    """Return the base checkout that ``original_code`` runs, or fail with the command that creates it."""
    # Absolute: base_site/sitecustomize.py compares it with the absolute sys.path entries of every process.
    base_dir = Path(os.environ.get("PERF_TEST__BASE_DIR", DEFAULT_BASE_DIR)).resolve()
    if not (base_dir / "airflow-core" / "src" / "airflow").is_dir():
        raise RuntimeError(
            f"No base checkout at {base_dir}. On the host, from the root of this checkout, run these "
            "commands. They create the default folder, dev/.perf-base: if PERF_TEST__BASE_DIR is set, "
            "use its folder in them instead.\n\n"
            f"{CREATE_BASE_COMMANDS}"
            "and run the test again. If git says that the folder already exists or is not a git "
            "repository, it is not a worktree: delete it and run the commands again. If git says it is a "
            "missing but already registered worktree, run `git worktree prune` first. Set "
            "PERF_TEST__BASE_DIR to use another folder under dev/."
        )
    return base_dir


def build_base_env(base_dir: Path) -> dict[str, str]:
    """Return ``os.environ`` set up so that every Python process loads Airflow from ``base_dir``."""
    env = os.environ.copy()
    # base_site/sitecustomize.py swaps this checkout's source folders on sys.path for the base checkout's.
    # Without filter, an unset PYTHONPATH leaves an empty entry, which puts the cwd on the base side's path.
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(BASE_SITE_DIR), env.get("PYTHONPATH")]))
    env["PERF_TEST__BASE_REMAP"] = f"{REPO_ROOT}={base_dir}"
    return env


def build_code_under_test(name: str) -> CodeUnderTest:
    if name == "original_code":
        base_dir = find_base_checkout()
        return CodeUnderTest(name=name, env=build_base_env(base_dir), source_root=base_dir)
    return CodeUnderTest(name=name, env=os.environ.copy(), source_root=REPO_ROOT)


def run_airflow(code: CodeUnderTest, *args: str) -> None:
    """Run an ``airflow`` CLI command with the code of ``code``."""
    subprocess.run(["airflow", *args], check=True, env=code.env)


def run_with_code(code: CodeUnderTest, script: Path, command: str, *args: str) -> Any:
    """
    Run ``script command args`` with the code of ``code`` and return the JSON it wrote to ``--out``.

    For work that must match that side's schema and serializer: ``harness_db.py`` and the scenario
    scripts next to it.
    """
    with tempfile.NamedTemporaryFile("r", suffix=".json") as out:
        subprocess.run(
            [sys.executable, str(script), command, *args, "--out", out.name],
            check=True,
            env=code.env,
        )
        return json.load(out)


def create_runs(
    code: CodeUnderTest, *, dag_folder: str, specs: list[dict[str, Any]]
) -> list[tuple[str, str]]:
    """
    Serialize the Dags of ``dag_folder`` and create the Dag runs of ``specs``, with the code of ``code``.

    Both write through the ORM and the serializer, so they must run with the same code as the processes:
    the two sides can differ in schema and serialized format.
    """
    runs = run_with_code(
        code, HARNESS_DB_SCRIPT, "create-runs", "--dag-folder", dag_folder, "--specs", json.dumps(specs)
    )
    return [(dag_id, run_id) for dag_id, run_id in runs]

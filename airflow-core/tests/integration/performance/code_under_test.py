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

Each side is an environment for the subprocesses. The base side puts the base checkout's sources ahead of
the editable installs on ``PYTHONPATH``, so every Airflow process, migration and Dag serialization of that
test case runs the base code. The harness itself always comes from this checkout.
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
CREATE_BASE_COMMAND = 'git worktree add --detach dev/.perf-base "$(git merge-base HEAD main)"'


@dataclass(frozen=True)
class CodeUnderTest:
    """One side of the comparison: its test case name and the environment its processes run with."""

    name: str
    env: dict[str, str]
    source_root: Path

    def describe(self) -> str:
        """Where this side's processes import Airflow from, and the newest migration it ships."""
        imported_from = subprocess.run(
            [
                sys.executable,
                "-c",
                "import airflow, airflow.sdk; print(airflow.__file__, airflow.sdk.__file__)",
            ],
            check=True,
            capture_output=True,
            text=True,
            env=self.env,
        ).stdout.split()
        versions = self.source_root / "airflow-core" / "src" / "airflow" / "migrations" / "versions"
        newest = max((path.name for path in versions.glob("0*.py")), default="none")
        return f"{self.name}: imports {' and '.join(imported_from)} (newest migration {newest})"


def find_base_checkout() -> Path:
    """Return the base checkout that ``original_code`` runs, or fail with the command that creates it."""
    base_dir = Path(os.environ.get("PERF_TEST__BASE_DIR", DEFAULT_BASE_DIR))
    if not (base_dir / "airflow-core" / "src" / "airflow").is_dir():
        raise RuntimeError(
            f"No base checkout at {base_dir}. On the host, from the root of this checkout, run:\n"
            f"    {CREATE_BASE_COMMAND}\n"
            "and run the test again. If git says the path is already registered (the folder was deleted "
            "without `git worktree remove`), run `git worktree prune` first. Set PERF_TEST__BASE_DIR to "
            "use another folder under dev/."
        )
    return base_dir


def build_base_env(base_dir: Path) -> dict[str, str]:
    """Return ``os.environ`` set up so that every Python process loads Airflow from ``base_dir``."""
    env = os.environ.copy()
    # base_site/sitecustomize.py swaps this checkout's source folders on sys.path for the base checkout's.
    env["PYTHONPATH"] = os.pathsep.join([str(BASE_SITE_DIR), env.get("PYTHONPATH", "")])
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

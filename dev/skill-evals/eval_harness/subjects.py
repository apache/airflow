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
"""Where the suites live and what each one tests, its subject.

A suite is a folder under ``dev/skill-evals/suites/`` that holds a ``cases.yaml``.
Its path names what it tests, its subject:

- ``agents-md/`` tests the root ``AGENTS.md``, and ``<dir>/agents-md/`` tests
  ``<dir>/AGENTS.md``, such as ``providers/agents-md/`` for ``providers/AGENTS.md``;
- ``<skill>/`` tests the skill folder ``.agents/skills/<skill>/``;
- ``<skill>/<path>/`` tests the skill's ``SKILL.md`` and the file at ``<path>`` in the
  skill, with any extension. ``airflow-translations/locales/zh-CN/`` tests
  ``SKILL.md`` and ``locales/zh-CN.md``, so each locale can have its own suite.

A folder between ``suites/`` and a suite is a group, and the files directly in it
(such as a shared ``schema.json``) belong to every suite under it.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

from eval_harness.exceptions import EvalSetupError
from eval_harness.repo import EVAL_DIR, REPO_ROOT

SUITES_DIR = REPO_ROOT / EVAL_DIR / "suites"
CASES_FILE_NAME = "cases.yaml"
# A suite folder with this name tests the AGENTS.md at its path instead of a skill.
AGENTS_MD_SUITE = "agents-md"
SKILLS_DIR = ".agents/skills"
# Each skill is linked into these folders for the agents that read skills from there; an
# agent cannot load a skill whose link is missing.
SKILL_LINK_DIRS = (".claude/skills", ".github/skills")


def find_suite_dirs(suites_dir: Path) -> list[Path]:
    """Return every folder under ``suites_dir`` that holds a ``cases.yaml``, sorted.

    Raises EvalSetupError when a suite folder holds another suite: the inner suite's
    files would then also count as the outer suite's own files.
    """
    dirs = sorted(path.parent for path in suites_dir.rglob(CASES_FILE_NAME))
    nested = [inner for inner in dirs if any(outer in inner.parents for outer in dirs)]
    if nested:
        names = ", ".join(get_suite_name(d, suites_dir) for d in nested)
        raise EvalSetupError(f"suites must not be nested inside other suites: {names}")
    return dirs


def get_suite_name(suite_dir: Path, suites_dir: Path) -> str:
    """Return the suite's name: its folder relative to ``suites_dir``, such as ``airflow-translations/locales/zh-CN``."""
    return suite_dir.relative_to(suites_dir).as_posix()


def list_files(repo_root: Path, paths: list[str], *, include_symlinks: bool = False) -> list[str]:
    """Return the regular files under ``paths`` (and symlinks, if asked), repo-relative and sorted.

    Untracked files count (a new case or locale guide matters before it is
    committed); ignored files do not.
    """
    output = subprocess.run(
        ["git", "-C", str(repo_root), "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--"]
        + paths,
        capture_output=True,
        check=True,
    ).stdout.decode()

    def is_listed(path: Path) -> bool:
        return include_symlinks if path.is_symlink() else path.is_file()

    return sorted({name for name in output.split("\0") if name and is_listed(repo_root / name)})


def is_agents_md_suite(suite_name: str) -> bool:
    """Return whether a suite tests an AGENTS.md file rather than a skill."""
    return suite_name.rsplit("/", 1)[-1] == AGENTS_MD_SUITE


def get_skill_name(suite_name: str) -> str | None:
    """Return the skill a suite tests, or None for an AGENTS.md suite."""
    return None if is_agents_md_suite(suite_name) else suite_name.split("/")[0]


def find_subject_paths(suite_name: str, repo_root: Path) -> list[str]:
    """Return the repo-relative paths a suite tests, found from its name.

    Raises EvalSetupError when the name points at nothing, such as a misspelled skill.
    """
    if is_agents_md_suite(suite_name):
        folder = suite_name.removesuffix(AGENTS_MD_SUITE)
        path = f"{folder}AGENTS.md"
        if not list_files(repo_root, [path]):
            raise EvalSetupError(f"suite {suite_name!r} names no AGENTS.md: {path} does not exist")
        return [path]
    skill, _, inner = suite_name.partition("/")
    skill_dir = f"{SKILLS_DIR}/{skill}"
    entry = f"{skill_dir}/SKILL.md"
    files = list_files(repo_root, [skill_dir])
    if entry not in files:
        raise EvalSetupError(
            f"suite {suite_name!r} names no skill: {entry} does not exist."
            f" A suite folder is named after a skill in {SKILLS_DIR}/, or ends in {AGENTS_MD_SUITE!r}"
        )
    links = [f"{folder}/{skill}" for folder in SKILL_LINK_DIRS]
    if not inner:
        return [skill_dir, *links]
    target = f"{skill_dir}/{inner}"
    if any(name.startswith(f"{target}/") for name in files):
        return [entry, target, *links]
    matches = [name for name in files if Path(name).with_suffix("").as_posix() == target]
    if not matches:
        raise EvalSetupError(f"suite {suite_name!r} names nothing in the skill: no file or folder {target}")
    return list(dict.fromkeys([entry, *matches, *links]))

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
"""The suites: reading and checking their cases, choosing which run, and planning their runs."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import yaml

from eval_harness import hashing, repo
from eval_harness.exceptions import EvalSetupError
from eval_harness.guidance import Version, is_guidance
from eval_harness.hashing import compute_suite_hash, is_suite_stale
from eval_harness.repo import run_git
from eval_harness.subjects import (
    CASES_FILE_NAME,
    find_subject_paths,
    find_suite_dirs,
    get_skill_name,
    get_suite_name,
)

# The JSON schema of the answer, in the suite folder or the nearest folder above it.
SCHEMA_FILE_NAME = "schema.json"
# Keys the engine reads from a case; everything else is passed to promptfoo unchanged.
ENGINE_CASE_KEYS = ("exclude_files",)
# The engine numbers each case in its test metadata; every result carries the number back.
CASE_NUMBER_KEY = "skill_eval_case"
# Which skills loaded is recorded for every case, not graded, so cases may not check it.
SKILL_LOAD_CHECKS = ("skill-used", "not-skill-used")


@dataclass(frozen=True)
class Case:
    """One case of ``cases.yaml``: the promptfoo test plus the keys the engine reads."""

    test: dict
    # The case's position in cases.yaml, which numbers its rows in the results.
    number: int
    # .gitignore patterns for the files that hold the case's answer; left out of its workspaces.
    exclude_files: tuple[str, ...] = ()


@dataclass(frozen=True)
class Suite:
    """A suite's settings and cases, checked and ready to plan."""

    name: str
    directory: Path
    subject: list[str]
    # The skill the suite tests, or None for an AGENTS.md suite.
    skill: str | None
    output_schema: dict
    cases: list[Case]
    # The hash of what the suite tests and of its own files, taken when the cases were read.
    content_hash: str


@dataclass(frozen=True)
class Run:
    """One promptfoo invocation: each of these versions asked each of these cases.

    The cases of a run leave out the same files: promptfoo fixes each provider's
    working directory, so cases that need other workspaces need another run.
    """

    versions: list[Version]
    cases: list[Case]
    exclude_files: tuple[str, ...]


def select_suites(suites_dir: Path, selected: str | None) -> tuple[list[Path], list[str]]:
    """Return the folders of the suites to run, and the names of the others.

    ``selected`` is a suite name (``agents-md``), a group (``airflow-translations``
    runs every suite under it) or ``all``. By default only the suites that are due
    run: those whose subject, cases or RUN_VERSION changed since their last recorded
    run, which is what the check-eval-hash hook reports.
    """
    dirs = {get_suite_name(d, suites_dir): d for d in find_suite_dirs(suites_dir)}
    if selected == "all":
        chosen = set(dirs)
    elif selected:
        chosen = {name for name in dirs if name == selected or name.startswith(f"{selected}/")}
        if not chosen:
            raise EvalSetupError(f"SUITE={selected!r} not found; available: {', '.join(dirs)}, all")
    else:
        chosen = {
            name
            for name, d in dirs.items()
            if is_suite_stale(d, suites_dir, repo.REPO_ROOT, hashing.RUN_VERSION)
        }
    return [dirs[name] for name in sorted(chosen)], sorted(set(dirs) - chosen)


def load_suite(directory: Path, suites_dir: Path, base_sha: str) -> Suite:
    """Read one suite's cases and answer schema; raise EvalSetupError for anything invalid."""
    name = get_suite_name(directory, suites_dir)
    subject = find_subject_paths(name, repo.REPO_ROOT)
    schema_path = find_schema_file(directory, suites_dir)
    cases = load_cases(name, directory, base_sha)
    return Suite(
        name=name,
        directory=directory,
        subject=subject,
        skill=get_skill_name(name),
        output_schema=json.loads(schema_path.read_text()),
        cases=cases,
        # Right after the cases: an edit made later, while the eval runs, must not be
        # recorded as run.
        content_hash=compute_suite_hash(directory, suites_dir, repo.REPO_ROOT, hashing.RUN_VERSION),
    )


def find_schema_file(directory: Path, suites_dir: Path) -> Path:
    """Return the ``schema.json`` nearest to the suite: in its folder, else in a group folder above it.

    Raises EvalSetupError when there is none. Only these folders count, because the
    suite's hash covers their files and no others.
    """
    for folder in (directory, *directory.parents):
        if folder == suites_dir:
            break
        if (folder / SCHEMA_FILE_NAME).is_file():
            return folder / SCHEMA_FILE_NAME
    raise EvalSetupError(
        f"{get_suite_name(directory, suites_dir)}: no {SCHEMA_FILE_NAME} in the suite folder"
        " or a group folder above it"
    )


def load_cases(suite_name: str, directory: Path, base_sha: str) -> list[Case]:
    """Read ``cases.yaml``; raise EvalSetupError for a case the engine cannot run."""
    tests = yaml.safe_load((directory / CASES_FILE_NAME).read_text()) or []
    if not tests:
        raise EvalSetupError(f"{suite_name}: cases.yaml has no cases")
    cases = []
    for number, test in enumerate(tests, start=1):
        where = f"{suite_name}: case {number} ({test.get('description')!r})"
        request = (test.get("vars") or {}).get("request")
        if not isinstance(request, str) or not request.strip():
            raise EvalSetupError(f"{where} needs vars.request, the task the agent is given")
        for check in test.get("assert") or []:
            if isinstance(check, dict) and check.get("type") in SKILL_LOAD_CHECKS:
                raise EvalSetupError(
                    f"{where}: remove the {check['type']} check. The results record which skills"
                    " loaded for every case, and loading is not graded."
                )
        if CASE_NUMBER_KEY in (test.get("metadata") or {}):
            raise EvalSetupError(f"{where}: metadata.{CASE_NUMBER_KEY} is set by the harness")
        exclude_files = test.get("exclude_files") or []
        if not isinstance(exclude_files, list) or not all(
            isinstance(pattern, str) and pattern.strip() for pattern in exclude_files
        ):
            raise EvalSetupError(f"{where}: exclude_files must be a list of .gitignore patterns")
        check_exclude_patterns(exclude_files, base_sha, where)
        cases.append(
            Case(test=build_promptfoo_test(test, number), number=number, exclude_files=tuple(exclude_files))
        )
    return cases


def check_exclude_patterns(patterns: list[str], base_sha: str, where: str) -> None:
    """Raise EvalSetupError for a pattern that matches no file at ``base_sha`` or matches guidance.

    Each pattern is checked on its own, so a typo can't hide behind another pattern
    that matches. Guidance is what the versions compare, so a case can't leave it out.
    """
    if not patterns:
        return
    with tempfile.TemporaryDirectory() as folder:
        env = {**os.environ, "GIT_INDEX_FILE": str(Path(folder) / "index")}
        run_git(["read-tree", base_sha], env)
        for pattern in patterns:
            matched = list_ignored(pattern, env)
            if not matched:
                raise EvalSetupError(
                    f"{where}: exclude_files pattern {pattern!r} matches no file on the base branch"
                )
            if guidance := [name for name in matched if is_guidance(name)]:
                raise EvalSetupError(
                    f"{where}: exclude_files pattern {pattern!r} matches guidance ({', '.join(guidance[:3])});"
                    " the versions compare guidance, so a case can't leave it out"
                )


def list_ignored(pattern: str, env: Mapping[str, str]) -> list[str]:
    """Return the files in the index of ``env`` that the .gitignore ``pattern`` matches."""
    listed = run_git(["ls-files", "-z", "--cached", "--ignored", f"--exclude={pattern}"], env)
    return [name for name in listed.split("\0") if name]


def plan_runs(suite: Suite, versions: list[Version]) -> list[Run]:
    """Group a suite's cases into promptfoo runs, one per distinct ``exclude_files`` list."""
    groups: dict[tuple[str, ...], list[Case]] = {}
    for case in suite.cases:
        groups.setdefault(case.exclude_files, []).append(case)
    return [Run(versions, cases, exclude_files) for exclude_files, cases in groups.items()]


def count_planned_answers(runs: list[Run], repeat: int) -> int:
    """Count the answers a complete run gets: every case, from every version, ``repeat`` times."""
    return sum(len(run.cases) * len(run.versions) * repeat for run in runs)


def build_promptfoo_test(test: dict, number: int) -> dict:
    """Return the case as promptfoo reads it: without the engine's keys, its text kept literal.

    Its metadata gets the case's ``number``, which every result of the case carries back.
    """
    promptfoo_test = {key: value for key, value in test.items() if key not in ENGINE_CASE_KEYS}
    promptfoo_test["metadata"] = {**(test.get("metadata") or {}), CASE_NUMBER_KEY: number}
    if promptfoo_test.get("vars"):
        promptfoo_test["vars"] = {
            name: protect_from_templating(value) for name, value in promptfoo_test["vars"].items()
        }
    if promptfoo_test.get("assert"):
        promptfoo_test["assert"] = [
            {**check, "value": protect_from_templating(check["value"])}
            if isinstance(check, dict) and "value" in check
            else check
            for check in promptfoo_test["assert"]
        ]
    return promptfoo_test


def protect_from_templating(value):
    """Return a case variable or check value that promptfoo passes on as written, not as a template."""
    # promptfoo renders top-level text variables and check values as Nunjucks templates,
    # which breaks on i18n placeholders such as {{count, number}}. Nested values are not
    # rendered, so only plain strings need the raw block.
    if isinstance(value, str) and ("{{" in value or "{%" in value):
        return "{% raw %}" + value + "{% endraw %}"
    return value

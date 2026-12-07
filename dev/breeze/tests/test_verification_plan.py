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

import inspect
import json
import shlex
import subprocess
from functools import cached_property
from typing import TYPE_CHECKING
from unittest.mock import Mock

import pytest
import yaml

from airflow_breeze.commands import developer_commands, testing_commands
from airflow_breeze.global_constants import DEFAULT_PYTHON_MAJOR_MINOR_VERSION, GithubEvents
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH
from airflow_breeze.utils.selective_checks import SelectiveChecks
from airflow_breeze.utils.verification_plan import (
    FLAG_COMMANDS,
    NOT_RUNNABLE_LOCALLY,
    PREK_JOBS,
    LeanSelectiveChecks,
    build_local_verification_plan,
    build_unit_test_items,
)

if TYPE_CHECKING:
    import click

NEUTRAL_COMMIT = "938f0c1f3cc4cbe867123ee8aa9f290f9f18100a"
# Exported by SelectiveChecks but no workflow job is gated on them (build-info pass-through only).
NOT_A_CI_JOB = {
    "run_amazon_tests",
    "run_api_tests",
    "run_ol_tests",
    "run_python_scans",
    "run_javascript_scans",
}


def _selective_checks(files: tuple[str, ...], default_branch: str = "main") -> SelectiveChecks:
    return SelectiveChecks(
        files=files,
        commit_ref=NEUTRAL_COMMIT,
        github_event=GithubEvents.PULL_REQUEST,
        pr_labels=tuple(),
        default_branch=default_branch,
    )


def _mock_selective_checks(**flags: object) -> Mock:
    sc = Mock(spec=SelectiveChecks)
    for flag in (*FLAG_COMMANDS, *PREK_JOBS, "run_unit_tests", "docs_build"):
        setattr(sc, flag, False)
    sc.skip_providers_tests = True
    sc.shared_distributions_as_json = "[]"
    sc.default_python_version = DEFAULT_PYTHON_MAJOR_MINOR_VERSION
    for flag, value in flags.items():
        setattr(sc, flag, value)
    return sc


@pytest.mark.parametrize("flag", sorted(FLAG_COMMANDS))
def test_each_flag_maps_to_its_commands(flag: str):
    result = build_local_verification_plan(
        _mock_selective_checks(**{flag: True}), (), "main", full_tests_needed=False
    )
    commands = [item["command"] for item in result["items"]]
    assert commands == [command for _, command, _ in FLAG_COMMANDS[flag]]


def test_agent_framework_commands_cover_every_framework_in_the_ci_matrix():
    workflow = AIRFLOW_ROOT_PATH / ".github" / "workflows" / "agent-framework-tests.yml"
    matrix = yaml.safe_load(workflow.read_text())["jobs"]["tests"]["strategy"]["matrix"]["framework"]

    frameworks = [
        shlex.split(shlex.split(command)[-1])[-1]
        for _, command, _ in FLAG_COMMANDS["run_agent_framework_tests"]
    ]

    assert sorted(frameworks) == sorted(matrix)


def test_docs_only_change_mirrors_the_ci_cell():
    files = ("airflow-core/docs/index.rst",)
    sc = _selective_checks(files)
    result = build_local_verification_plan(sc, files, "main", full_tests_needed=False)
    assert [item["command"] for item in result["items"]] == ["breeze build-docs apache-airflow task-sdk"]


def test_core_change_splits_db_and_non_db_cells():
    files = ("airflow-core/src/airflow/models/dag.py",)
    sc = _selective_checks(files)
    core_types = " ".join(c["test_types"] for c in json.loads(sc.core_test_types_list_as_strings_in_json))
    result = build_local_verification_plan(sc, files, "main", full_tests_needed=False)
    unit = [
        item["command"] for item in result["items"] if item["command"].startswith("breeze testing core-tests")
    ]
    assert unit == [
        "breeze testing core-tests --run-in-parallel --run-db-tests-only --backend sqlite "
        f"--python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION} --parallel-test-types {shlex.quote(core_types)}",
        "breeze testing core-tests --use-xdist --skip-db-tests --no-db-cleanup --backend none "
        f"--python {DEFAULT_PYTHON_MAJOR_MINOR_VERSION} --parallel-test-types {shlex.quote(core_types)}",
    ]


def test_unit_test_commands_pass_the_test_types_to_the_shell_verbatim():
    test_types = "Providers[amazon] $HOME;"
    for item in build_unit_test_items(
        "providers", json.dumps([{"description": "x", "test_types": test_types}])
    ):
        echo = item.command.replace("breeze testing providers-tests", "printf '%s\\n'", 1)
        printed = subprocess.run(["bash", "-c", echo], capture_output=True, text=True, check=True).stdout
        assert printed.splitlines()[-1] == test_types


def test_docs_command_passes_each_package_to_the_shell_verbatim():
    packages = ["amazon[x]", "$HOME;"]
    sc = _mock_selective_checks(docs_build=True, docs_list_as_string=" ".join(packages))
    (command,) = [
        item["command"]
        for item in build_local_verification_plan(sc, (), "main", full_tests_needed=False)["items"]
    ]
    echo = command.replace("breeze build-docs", "printf '%s\\n'", 1)
    printed = subprocess.run(["bash", "-c", echo], capture_output=True, text=True, check=True).stdout
    assert printed.splitlines() == packages


def test_every_selective_checks_run_flag_is_classified():
    run_flags = {
        name
        for name, value in inspect.getmembers(SelectiveChecks)
        if isinstance(value, cached_property)
        and (name.startswith("run_") or name in ("docs_build", "has_migrations"))
    }
    classified = (
        set(FLAG_COMMANDS)
        | NOT_RUNNABLE_LOCALLY
        | set(PREK_JOBS)
        | {"run_unit_tests", "docs_build"}
        | NOT_A_CI_JOB
    )
    assert run_flags - classified == set(), (
        "new SelectiveChecks flag: add it to FLAG_COMMANDS, NOT_RUNNABLE_LOCALLY, PREK_JOBS or NOT_A_CI_JOB"
    )
    assert classified - run_flags == set(), "classified flag no longer exists on SelectiveChecks"


@pytest.mark.parametrize("group", ["core", "providers"])
def test_unit_test_commands_use_the_same_flags_as_the_ci_script(group: str):
    ci_script = AIRFLOW_ROOT_PATH / "scripts" / "ci" / "testing" / "run_unit_tests.sh"
    ci_flag_sets = {
        frozenset(shlex.split(line)[3:])
        for line in ci_script.read_text().splitlines()
        if line.strip().startswith(f"breeze testing {group}-tests")
    }
    for item in build_unit_test_items(group, json.dumps([{"description": "x", "test_types": "Always"}])):
        tokens = shlex.split(item.command)[3:]
        cut = tokens.index("--parallel-test-types")
        flags = _drop_option(tokens[:cut] + tokens[cut + 2 :], "--python")
        # CI picks the database with the BACKEND env var, not with a flag.
        if flags[-2:] == ["--backend", "sqlite"]:
            flags = flags[:-2]
        assert frozenset(flags) in ci_flag_sets, item.command


def _get_breeze_command(tokens: list[str]) -> click.Command | None:
    if tokens[:2] == ["breeze", "testing"]:
        return testing_commands.testing_group.commands[tokens[2]]
    if tokens[:2] == ["breeze", "shell"]:
        return developer_commands.shell
    return None


@pytest.mark.parametrize("param", ["backend", "python"])
def test_commands_pass_the_options_breeze_caches(param: str):
    """breeze caches --backend and --python, so a command without them reuses an earlier choice."""
    commands = [command for items in FLAG_COMMANDS.values() for _, command, _ in items]
    for group in ("core", "providers"):
        commands += [
            item.command
            for item in build_unit_test_items(
                group, json.dumps([{"description": "x", "test_types": "Always"}])
            )
        ]
    for command in commands:
        tokens = shlex.split(command)
        breeze_command = _get_breeze_command(tokens)
        if breeze_command and any(option.name == param for option in breeze_command.params):
            assert f"--{param}" in tokens, command


def _drop_option(tokens: list[str], option: str) -> list[str]:
    if option not in tokens:
        return tokens
    index = tokens.index(option)
    return tokens[:index] + tokens[index + 2 :]


def test_api_client_commands_follow_the_ci_job():
    workflow = yaml.safe_load(
        (AIRFLOW_ROOT_PATH / ".github" / "workflows" / "ci-image-checks.yml").read_text()
    )
    # CI also copies the client into an apache/airflow-client-python checkout to show the diff.
    ci_commands = [
        _drop_option(shlex.split(step["run"]), "--python-client-repo")
        for step in workflow["jobs"]["test-python-api-client"]["steps"]
        if step.get("run", "").startswith("breeze ")
    ]
    verify_commands = []
    for _, command, _ in FLAG_COMMANDS["run_api_codegen"]:
        tokens = shlex.split(command)
        tokens = _drop_option(tokens[tokens.index("breeze") :], "--backend")
        verify_commands.append(_drop_option(tokens, "--python"))
    assert verify_commands == ci_commands


def test_api_client_is_prepared_with_the_default_python():
    prepare, _ = FLAG_COMMANDS["run_api_codegen"]
    tokens = shlex.split(prepare[1])
    assert tokens[: tokens.index("breeze")] == [
        "uv",
        "run",
        "--isolated",
        "--python",
        DEFAULT_PYTHON_MAJOR_MINOR_VERSION,
        "--project",
        "dev/breeze",
        "--locked",
    ]


def test_empty_diff_lists_nothing():
    plan = build_local_verification_plan(_selective_checks(()), (), "main", full_tests_needed=False)
    assert plan["items"] == []
    assert plan["manual_prek_hooks"] == []


def test_prek_jobs_are_not_listed():
    files = (
        "providers/amazon/src/airflow/providers/amazon/hooks/s3.py",
        "airflow-core/src/airflow/migrations/versions/0001_example.py",
    )
    sc = _selective_checks(files)
    assert all(getattr(sc, flag) for flag in PREK_JOBS)
    plan = build_local_verification_plan(sc, files, "main", full_tests_needed=False)
    assert not any("prek" in item["command"] for item in plan["items"])
    assert plan["manual_prek_hooks"] == ["mypy-providers", "migration-round-trip"]


@pytest.mark.parametrize("hook", sorted(PREK_JOBS.values()))
def test_prek_job_hooks_are_not_installed_by_default(hook: str):
    stages = [
        entry.get("stages", ["pre-commit"])
        for config in [
            AIRFLOW_ROOT_PATH / ".pre-commit-config.yaml",
            *AIRFLOW_ROOT_PATH.glob("*/.pre-commit-config.yaml"),
        ]
        for repo in yaml.safe_load(config.read_text()).get("repos", [])
        for entry in repo.get("hooks", [])
        if entry.get("id") == hook
    ]
    assert stages, f"{hook} is not defined in any .pre-commit-config.yaml"
    assert all("pre-commit" not in hook_stages for hook_stages in stages)


def test_release_branch_drops_providers_tests():
    files = ("airflow-core/src/airflow/models/dag.py",)
    result = build_local_verification_plan(
        _selective_checks(files, default_branch="v3-1-test"), files, "v3-1-test", full_tests_needed=False
    )
    commands = [item["command"] for item in result["items"]]
    assert any(command.startswith("breeze testing core-tests") for command in commands)
    assert not any(command.startswith("breeze testing providers-tests") for command in commands)


def test_lean_plan_skips_the_full_suite_expansion_for_ci_tooling_changes():
    files = ("dev/breeze/src/airflow_breeze/breeze.py",)
    ci = _selective_checks(files)
    lean = LeanSelectiveChecks(
        files=files, commit_ref=NEUTRAL_COMMIT, github_event=GithubEvents.PULL_REQUEST, default_branch="main"
    )
    assert ci.full_tests_needed is True
    full_commands = [
        i["command"]
        for i in build_local_verification_plan(ci, files, "main", full_tests_needed=True)["items"]
    ]
    lean_commands = [
        i["command"]
        for i in build_local_verification_plan(lean, files, "main", full_tests_needed=True)["items"]
    ]
    assert any(c.startswith("breeze testing core-tests") for c in full_commands)
    assert not any(c.startswith("breeze testing") for c in lean_commands)
    assert "cd dev/breeze && uv run --locked pytest" in lean_commands


def test_lean_and_full_plans_agree_when_the_change_does_not_expand():
    files = ("airflow-core/src/airflow/models/dag.py",)
    lean = LeanSelectiveChecks(
        files=files, commit_ref=NEUTRAL_COMMIT, github_event=GithubEvents.PULL_REQUEST, default_branch="main"
    )
    assert (
        build_local_verification_plan(lean, files, "main", full_tests_needed=False)["items"]
        == (
            build_local_verification_plan(_selective_checks(files), files, "main", full_tests_needed=False)[
                "items"
            ]
        )
    )


@pytest.mark.parametrize(
    ("files", "expected"),
    [
        pytest.param(("shared/logging/src/airflow_shared/logging/config.py",), True, id="shared-change"),
        pytest.param(("airflow-core/docs/index.rst",), False, id="docs-change"),
    ],
)
def test_shared_distributions_tests_are_listed_only_for_their_files(files, expected):
    plan = build_local_verification_plan(_selective_checks(files), files, "main", full_tests_needed=False)
    assert any(i["command"].startswith("for dist in shared/*/") for i in plan["items"]) is expected


def test_full_plan_adds_breeze_tests_for_any_change():
    files = ("airflow-core/docs/index.rst",)
    sc = _selective_checks(files)
    lean = build_local_verification_plan(sc, files, "main", full_tests_needed=False)["items"]
    full = build_local_verification_plan(sc, files, "main", full_tests_needed=False, full=True)["items"]
    assert [i["command"] for i in full] == [
        *(i["command"] for i in lean),
        "cd dev/breeze && uv run --locked pytest",
    ]


def test_full_plan_does_not_duplicate_breeze_tests_for_a_breeze_change():
    files = ("dev/breeze/src/airflow_breeze/breeze.py",)
    full = build_local_verification_plan(
        _selective_checks(files), files, "main", full_tests_needed=True, full=True
    )
    assert [i["command"] for i in full["items"]].count("cd dev/breeze && uv run --locked pytest") == 1

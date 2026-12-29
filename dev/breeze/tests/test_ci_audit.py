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

import json
import subprocess
from datetime import UTC, datetime
from unittest import mock

import pytest
from click.testing import CliRunner

from airflow_breeze.commands.ci_commands import audit
from airflow_breeze.utils.ci_audit import (
    CheckResult,
    CheckStatus,
    Role,
    find_idle_fork_workflows,
    run_audit,
    run_tool,
)
from airflow_breeze.utils.confirm import Answer
from airflow_breeze.utils.fork_ci_gate import GateConfig

REMOTES_OK = (
    "origin\tgit@github.com:someone/airflow.git (fetch)\n"
    "upstream\thttps://github.com/apache/airflow.git (fetch)\n"
)


# (return code, stdout) or (return code, stdout, stderr) of a command.
Output = tuple[int, str] | tuple[int, str, str]

NOT_A_MEMBER: Output = (1, "", "gh: Not Found (HTTP 404)")

ACTIONS_ALLOWED: Output = (0, json.dumps({"enabled": True, "allowed_actions": "all"}))

NO_REF: Output = (1, "", "gh: No ref found for: breeze-ci-audit..probe (HTTP 422)")

PAUSED: Output = (1, "", "gh: Actions has been disabled for this repository. (HTTP 422)")

HEAD_SHA = "c" * 40

RUN_URL = "https://github.com/someone/airflow/actions/runs/1"


def _machine(**overrides: Output | None) -> dict[str, Output | None]:
    """Outputs of every command the audit runs, keyed by a short name."""
    machine: dict[str, Output | None] = {
        "gh_version": (0, "gh version 2.80.0 (2026-09-01)"),
        "login": (0, "someone"),
        "remotes": (0, REMOTES_OK),
        "repo": (0, json.dumps({"owner": "someone", "parent": "apache/airflow"})),
        "membership": NOT_A_MEMBER,
        "private_membership": (1, ""),
        "workflow": (0, "active"),
        "actions": ACTIONS_ALLOWED,
        "dispatch": NO_REF,
        "fork_workflows": (0, ".github/workflows/ci-amd.yml\n"),
        "behind": (0, "12"),
        "branch": (0, "my-change"),
        "tracking": (0, "origin/my-change"),
        "head": (0, HEAD_SHA),
        "pushed": (0, HEAD_SHA),
        "tracking_in_head": (0, ""),
        "head_in_tracking": (1, ""),
        "fork_run": (0, f"completed\tsuccess\t{RUN_URL}"),
    }
    machine.update(overrides)
    return machine


def _runner(machine):
    keys = {
        ("gh", "--version"): "gh_version",
        ("gh", "api", "user", "--jq", ".login"): "login",
        ("git", "remote", "-v"): "remotes",
        ("gh", "api", "orgs/apache/public_members/someone"): "membership",
        ("gh", "api", "user/memberships/orgs/apache", "--jq", ".state"): "private_membership",
        ("git", "rev-parse", "--abbrev-ref", "HEAD"): "branch",
        ("git", "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"): "tracking",
        ("git", "rev-parse", "HEAD"): "head",
        ("git", "merge-base", "--is-ancestor", "origin/my-change", "HEAD"): "tracking_in_head",
        ("git", "merge-base", "--is-ancestor", "HEAD", "origin/my-change"): "head_in_tracking",
    }

    def run(command):
        command = tuple(command)
        key = keys.get(command)
        if key is None and command[:2] == ("git", "rev-parse") and command[2].startswith("origin/"):
            key = "pushed"
        if key is None and command[:2] == ("gh", "api"):
            if command[2].endswith("/dispatches"):
                key = "dispatch"
            elif "/runs?head_sha=" in command[2]:
                key = "fork_run"
            elif command[2].endswith("/actions/workflows"):
                key = "fork_workflows"
            elif "/actions/workflows/" in command[2]:
                key = "workflow"
            elif command[2].endswith("/actions/permissions"):
                key = "actions"
            elif "/compare/" in command[2]:
                key = "behind"
            elif command[2].startswith("repos/"):
                key = "repo"
        if key is None:
            raise AssertionError(f"unexpected command {command}")
        returncode, stdout, *stderr = machine[key]
        return subprocess.CompletedProcess(list(command), returncode, stdout=stdout, stderr="".join(stderr))

    return run


ENABLED = GateConfig(enabled=True)


def _audit(machine, config=ENABLED, collaborators=frozenset(), idle_workflows=frozenset({"stale.yml"})):
    return {
        result.number: result
        for result in run_audit(
            run=_runner(machine), config=config, collaborators=collaborators, idle_workflows=idle_workflows
        )
    }


def test_healthy_external_setup():
    results = _audit(_machine())

    assert [r.status for r in results.values()] == [
        CheckStatus.OK,
        CheckStatus.OK,
        CheckStatus.OK,
        CheckStatus.INFO,
        CheckStatus.OK,
        CheckStatus.OK,
        CheckStatus.INFO,
        CheckStatus.OK,
        CheckStatus.OK,
    ]
    assert results[4].finding == f"you are a {Role.EXTERNAL.value}"


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        pytest.param({"gh_version": (1, "")}, "not installed", id="no-gh"),
        pytest.param({"gh_version": (0, "gh version 2.10.0")}, "older than", id="old-gh"),
        pytest.param({"login": (1, "")}, "not authenticated", id="not-logged-in"),
    ],
)
def test_gh_problems_stop_the_audit(overrides, message):
    results = _audit(_machine(**overrides))

    assert list(results) == [1]
    assert results[1].status == CheckStatus.FAIL
    assert message in results[1].finding


@pytest.mark.parametrize(
    ("remotes", "fix"),
    [
        pytest.param(
            "origin\thttps://github.com/apache/airflow.git (fetch)\n",
            (
                "git remote rename origin upstream",
                "git remote add origin https://github.com/someone/airflow.git",
            ),
            id="cloned-upstream-as-origin",
        ),
        pytest.param(
            "origin\tgit@github.com:apache/airflow.git (fetch)\n",
            (
                "git remote rename origin upstream",
                "git remote add origin git@github.com:someone/airflow.git",
            ),
            id="cloned-upstream-as-origin-ssh",
        ),
        pytest.param(
            "origin\tgit@github-personal:apache/airflow.git (fetch)\n",
            (
                "git remote rename origin upstream",
                "git remote add origin git@github-personal:someone/airflow.git",
            ),
            id="cloned-upstream-as-origin-ssh-alias",
        ),
        pytest.param(
            "origin\tgit@github.com:someone/airflow.git (fetch)\napache\thttps://github.com/apache/airflow (fetch)\n",
            ("git remote rename apache upstream",),
            id="upstream-named-apache",
        ),
        pytest.param(
            "origin\tgit@github.com:someone/airflow.git (fetch)\n",
            ("git remote add upstream https://github.com/apache/airflow.git",),
            id="no-upstream",
        ),
        pytest.param(
            "origin\thttps://github.com/apache/airflow.git (fetch)\n"
            "upstream\thttps://github.com/apache/airflow.git (fetch)\n",
            ("git remote set-url origin https://github.com/someone/airflow.git",),
            id="origin-also-upstream",
        ),
        pytest.param(
            "origin\tgit@github.com:apache/airflow.git (fetch)\n"
            "upstream\tgit@github.com:apache/airflow.git (fetch)\n",
            ("git remote set-url origin git@github.com:someone/airflow.git",),
            id="origin-also-upstream-ssh",
        ),
        pytest.param(
            "origin\tgit@github.com:someone/airflow.git (fetch)\n"
            "upstream\thttps://github.com/someone-else/airflow.git (fetch)\n",
            ("git remote set-url upstream https://github.com/apache/airflow.git",),
            id="upstream-points-elsewhere",
        ),
    ],
)
def test_remote_fixes(remotes, fix):
    results = _audit(_machine(remotes=(0, remotes)))

    assert results[2].status == CheckStatus.FAIL
    assert results[2].fix == fix


def test_origin_is_not_added_when_the_remotes_fix_repoints_it():
    results = _audit(
        _machine(
            remotes=(
                0,
                "origin\thttps://github.com/apache/airflow.git (fetch)\n"
                "upstream\thttps://github.com/apache/airflow.git (fetch)\n",
            )
        )
    )

    assert results[3].fix == ("gh repo fork apache/airflow --remote=false",)


def test_origin_is_added_once_when_upstream_was_cloned_as_origin():
    results = _audit(_machine(remotes=(0, "origin\thttps://github.com/apache/airflow.git (fetch)\n")))

    assert results[3].fix == ("gh repo fork apache/airflow --remote=false",)


@pytest.mark.parametrize(
    ("remotes", "origin_url"),
    [
        pytest.param(
            "upstream\tgit@github.com:apache/airflow.git (fetch)\n",
            "git@github.com:someone/airflow.git",
            id="ssh-upstream",
        ),
        pytest.param(
            "upstream\thttps://github.com/apache/airflow.git (fetch)\n"
            "work\tgit@github-work:company/project.git (fetch)\n",
            "https://github.com/someone/airflow.git",
            id="https-upstream-ignores-unrelated-ssh-alias",
        ),
    ],
)
def test_origin_is_added_with_the_protocol_of_upstream(remotes, origin_url):
    results = _audit(_machine(remotes=(0, remotes)))

    assert results[3].fix == (
        "gh repo fork apache/airflow --remote=false",
        f"git remote add origin {origin_url}",
    )


@pytest.mark.parametrize(
    ("repo", "message"),
    [
        pytest.param(json.dumps({"owner": "someone", "parent": None}), "is not a fork", id="not-a-fork"),
        pytest.param(
            json.dumps({"owner": "other", "parent": "apache/airflow"}), "is not owned", id="not-owned"
        ),
    ],
)
def test_fork_problems(repo, message):
    results = _audit(_machine(repo=(0, repo)))

    assert results[3].status == CheckStatus.FAIL
    assert message in results[3].finding
    assert 5 not in results


@pytest.mark.parametrize(
    ("config", "membership", "collaborators", "workflow", "role", "status", "fix"),
    [
        pytest.param(
            GateConfig(enabled=True),
            NOT_A_MEMBER,
            frozenset(),
            (0, "disabled_fork"),
            Role.EXTERNAL,
            CheckStatus.FAIL,
            ("gh workflow enable ci-amd.yml -R someone/airflow",),
            id="external-disabled",
        ),
        pytest.param(
            GateConfig(enabled=True),
            NOT_A_MEMBER,
            frozenset(),
            (1, "", "gh: Not Found (HTTP 404)"),
            Role.EXTERNAL,
            CheckStatus.FAIL,
            (
                "gh repo sync someone/airflow --branch main",
                "gh workflow enable ci-amd.yml -R someone/airflow",
            ),
            id="external-missing-workflow",
        ),
        pytest.param(
            GateConfig(enabled=False),
            NOT_A_MEMBER,
            frozenset(),
            (0, "disabled_fork"),
            Role.EXTERNAL,
            CheckStatus.INFO,
            (),
            id="external-before-switch-on",
        ),
        pytest.param(
            GateConfig(enabled=False, pilot={"someone": datetime(2026, 10, 20, tzinfo=UTC)}),
            NOT_A_MEMBER,
            frozenset(),
            (0, "disabled_fork"),
            Role.PILOT,
            CheckStatus.FAIL,
            ("gh workflow enable ci-amd.yml -R someone/airflow",),
            id="pilot-disabled",
        ),
        pytest.param(
            GateConfig(enabled=True),
            (0, ""),
            frozenset(),
            (0, "active"),
            Role.COMMITTER,
            CheckStatus.OK,
            (),
            id="committer-enabled-is-not-a-failure",
        ),
        pytest.param(
            GateConfig(enabled=True),
            NOT_A_MEMBER,
            frozenset(),
            (1, "", "HTTP 502: Bad Gateway"),
            Role.EXTERNAL,
            CheckStatus.INFO,
            (),
            id="workflow-call-failed",
        ),
        pytest.param(
            GateConfig(enabled=True, pilot={"someone": datetime(2026, 10, 20, tzinfo=UTC)}),
            (0, ""),
            frozenset(),
            (0, "disabled_fork"),
            Role.PILOT,
            CheckStatus.FAIL,
            ("gh workflow enable ci-amd.yml -R someone/airflow",),
            id="committer-in-the-pilot",
        ),
        pytest.param(
            GateConfig(enabled=True),
            NOT_A_MEMBER,
            frozenset({"SomeOne"}),
            (0, "disabled_manually"),
            Role.COLLABORATOR,
            CheckStatus.OK,
            (),
            id="collaborator-disabled",
        ),
        pytest.param(
            GateConfig(enabled=True, allowlist={"Org": ("someone",)}),
            NOT_A_MEMBER,
            frozenset(),
            (0, "disabled_fork"),
            Role.EXEMPTED,
            CheckStatus.OK,
            (),
            id="exempted-disabled",
        ),
        pytest.param(
            GateConfig(enabled=True),
            (1, "", "HTTP 502: Bad Gateway"),
            frozenset(),
            (0, "disabled_fork"),
            Role.UNKNOWN,
            CheckStatus.INFO,
            (),
            id="membership-not-checked",
        ),
    ],
)
def test_fork_workflows_by_role(config, membership, collaborators, workflow, role, status, fix):
    results = _audit(_machine(membership=membership, workflow=workflow), config, collaborators)

    assert results[4].finding == f"you are a {role.value}"
    assert results[5].status == status
    assert results[5].fix == fix


ENABLE_ALL_ACTIONS = (
    "gh api -X PUT repos/someone/airflow/actions/permissions -F enabled=true -f allowed_actions=all",
)


@pytest.mark.parametrize(
    ("membership", "actions", "status", "finding", "fix"),
    [
        pytest.param(
            NOT_A_MEMBER,
            (0, json.dumps({"enabled": False})),
            CheckStatus.FAIL,
            "GitHub Actions is disabled in someone/airflow, so `Tests (AMD)` never runs",
            ENABLE_ALL_ACTIONS,
            id="actions-disabled",
        ),
        pytest.param(
            NOT_A_MEMBER,
            (0, json.dumps({"enabled": True, "allowed_actions": "local_only"})),
            CheckStatus.FAIL,
            "someone/airflow limits the actions workflows may use (`local_only`); "
            "`Tests (AMD)` uses actions from other repositories, so it fails to start",
            ENABLE_ALL_ACTIONS,
            id="local-actions-only",
        ),
        pytest.param(
            NOT_A_MEMBER,
            (0, json.dumps({"enabled": True, "allowed_actions": "selected"})),
            CheckStatus.FAIL,
            "someone/airflow limits the actions workflows may use (`selected`); "
            "`Tests (AMD)` uses actions from other repositories, so it fails to start",
            ENABLE_ALL_ACTIONS,
            id="selected-actions-only",
        ),
        pytest.param(
            NOT_A_MEMBER,
            (1, "", "HTTP 502: Bad Gateway"),
            CheckStatus.INFO,
            "could not check the GitHub Actions settings of someone/airflow: HTTP 502: Bad Gateway",
            (),
            id="settings-not-read",
        ),
        pytest.param(
            (0, ""),
            (0, json.dumps({"enabled": False})),
            CheckStatus.OK,
            "`Tests (AMD)` is active in someone/airflow",
            (),
            id="committer-actions-disabled",
        ),
    ],
)
def test_fork_actions_settings(membership, actions, status, finding, fix):
    results = _audit(_machine(membership=membership, actions=actions))

    assert (results[5].status, results[5].finding, results[5].fix) == (status, finding, fix)


@pytest.mark.parametrize(
    ("workflow", "finding", "fix"),
    [
        pytest.param(
            (0, "disabled_manually"),
            "`Tests (AMD)` is disabled_manually in someone/airflow; enable it; also, "
            "GitHub Actions is disabled in someone/airflow, so `Tests (AMD)` never runs",
            (*ENABLE_ALL_ACTIONS, "gh workflow enable ci-amd.yml -R someone/airflow"),
            id="workflow-disabled",
        ),
        pytest.param(
            (1, "", "gh: Not Found (HTTP 404)"),
            "`Tests (AMD)` is missing in someone/airflow; enable it; also, "
            "GitHub Actions is disabled in someone/airflow, so `Tests (AMD)` never runs",
            (
                *ENABLE_ALL_ACTIONS,
                "gh repo sync someone/airflow --branch main",
                "gh workflow enable ci-amd.yml -R someone/airflow",
            ),
            id="workflow-missing",
        ),
        pytest.param(
            (1, "", "HTTP 502: Bad Gateway"),
            "GitHub Actions is disabled in someone/airflow, so `Tests (AMD)` never runs; "
            "could not check `Tests (AMD)` in someone/airflow: HTTP 502: Bad Gateway",
            ENABLE_ALL_ACTIONS,
            id="workflow-not-read",
        ),
    ],
)
def test_actions_disabled_reported_whatever_the_workflow_state(workflow, finding, fix):
    results = _audit(_machine(workflow=workflow, actions=(0, json.dumps({"enabled": False}))))

    assert (results[5].status, results[5].finding, results[5].fix) == (CheckStatus.FAIL, finding, fix)


@pytest.mark.parametrize(
    ("membership", "dispatch", "status", "finding", "fix"),
    [
        pytest.param(
            NOT_A_MEMBER,
            PAUSED,
            CheckStatus.FAIL,
            "GitHub has paused GitHub Actions in someone/airflow, so `Tests (AMD)` never runs although "
            "the settings allow it; turn it back on from the banner on the fork's Actions page",
            ("echo Open https://github.com/someone/airflow/actions and enable the workflows",),
            id="paused",
        ),
        pytest.param(
            NOT_A_MEMBER,
            (1, "", "HTTP 502: Bad Gateway"),
            CheckStatus.INFO,
            "`Tests (AMD)` is active in someone/airflow, but could not check whether GitHub has paused "
            "GitHub Actions there",
            (),
            id="probe-failed",
        ),
        pytest.param(
            (0, ""),
            PAUSED,
            CheckStatus.OK,
            "`Tests (AMD)` is active in someone/airflow",
            (),
            id="committer-not-probed",
        ),
    ],
)
def test_actions_paused_by_github(membership, dispatch, status, finding, fix):
    results = _audit(_machine(membership=membership, dispatch=dispatch))

    assert (results[5].status, results[5].finding, results[5].fix) == (status, finding, fix)


@pytest.mark.parametrize(
    ("membership", "fork_workflows", "expected"),
    [
        pytest.param(
            NOT_A_MEMBER,
            (0, ".github/workflows/ci-amd.yml\n.github/workflows/stale.yml\n.github/workflows/ci-arm.yml\n"),
            (
                CheckStatus.FAIL,
                "someone/airflow has workflows that start only on a schedule or after another workflow, so "
                "every run they start there is wasted; GitHub pauses GitHub Actions in forks that waste runs",
                (
                    "gh workflow disable ci-arm.yml -R someone/airflow",
                    "gh workflow disable stale.yml -R someone/airflow",
                ),
            ),
            id="idle-workflows-active",
        ),
        pytest.param(
            NOT_A_MEMBER,
            (0, ".github/workflows/ci-amd.yml\n"),
            (CheckStatus.OK, "no workflow in someone/airflow starts runs that fork CI does not need", ()),
            id="idle-workflows-disabled",
        ),
        pytest.param(
            NOT_A_MEMBER,
            (1, "", "HTTP 502: Bad Gateway"),
            (
                CheckStatus.INFO,
                "could not list the workflows of someone/airflow: HTTP 502: Bad Gateway",
                (),
            ),
            id="listing-failed",
        ),
    ],
)
def test_idle_fork_workflows(membership, fork_workflows, expected):
    results = _audit(
        _machine(membership=membership, fork_workflows=fork_workflows),
        idle_workflows=frozenset({"stale.yml", "ci-arm.yml"}),
    )

    assert (results[8].status, results[8].finding, results[8].fix) == expected


def test_idle_fork_workflows_not_checked_for_committers():
    results = _audit(_machine(membership=(0, ""), fork_workflows=(0, ".github/workflows/stale.yml\n")))

    assert 8 not in results


def test_find_idle_fork_workflows(tmp_path):
    workflows = {
        "cron.yml": "on:\n  schedule:\n    - cron: '0 0 * * *'\n",
        "cron-or-manual.yml": "on:\n  schedule:\n    - cron: '0 0 * * *'\n  workflow_dispatch:\n",
        "after-ci.yml": "on:\n  workflow_run:\n    workflows: ['Tests (AMD)']\n",
        "quoted-on.yaml": '"on": [schedule]\n',
        "cron-and-push.yml": "on:\n  schedule:\n    - cron: '0 0 * * *'\n  push:\n",
        "reusable.yml": "on:\n  workflow_call:\n  schedule:\n    - cron: '0 0 * * *'\n",
        "manual-only.yml": "on: workflow_dispatch\n",
        "push.yml": "on: push\n",
    }
    for name, text in workflows.items():
        (tmp_path / name).write_text(f"{text}jobs: {{}}\n")

    assert find_idle_fork_workflows(tmp_path) == {
        "cron.yml",
        "cron-or-manual.yml",
        "after-ci.yml",
        "quoted-on.yaml",
    }


@pytest.mark.parametrize(
    ("behind", "status"),
    [
        pytest.param((0, "200"), CheckStatus.OK, id="at-threshold"),
        pytest.param((0, "201"), CheckStatus.FAIL, id="too-far-behind"),
        pytest.param((1, ""), CheckStatus.INFO, id="compare-failed"),
    ],
)
def test_fork_main_freshness(behind, status):
    results = _audit(_machine(behind=behind))

    assert results[6].status == status


@mock.patch("airflow_breeze.commands.ci_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_commands.user_confirm", autospec=True, return_value=Answer.YES)
@mock.patch("airflow_breeze.utils.ci_audit.run_audit", autospec=True)
@pytest.mark.parametrize(
    ("args", "second_report", "returncode", "exit_code", "expected_commands"),
    [
        pytest.param([], None, 0, 1, [], id="report-only"),
        pytest.param(
            ["--fix"],
            [],
            0,
            0,
            [["git", "remote", "add", "upstream", "u"], ["git", "fetch", "upstream"]],
            id="fixed",
        ),
        pytest.param(
            ["--fix"], [], 1, 1, [["git", "remote", "add", "upstream", "u"]], id="fix-command-failed"
        ),
    ],
)
def test_audit_command(
    mock_run_audit,
    mock_confirm,
    mock_run_command,
    args,
    second_report,
    returncode,
    exit_code,
    expected_commands,
):
    mock_run_command.return_value.returncode = returncode
    failing = [
        CheckResult(
            2, "remotes", CheckStatus.FAIL, "no upstream", ("git remote add upstream u", "git fetch upstream")
        )
    ]
    mock_run_audit.side_effect = [failing] if second_report is None else [failing, second_report]

    result = CliRunner().invoke(audit, args)

    assert result.exit_code == exit_code, result.output
    assert [c.args[0] for c in mock_run_command.call_args_list] == expected_commands


@pytest.mark.parametrize(
    ("branch", "tracking", "expected"),
    [
        pytest.param((0, "main"), (0, "origin/main"), "create a branch", id="on-main"),
        pytest.param((0, "fix"), (1, ""), "has no upstream", id="untracked"),
        pytest.param((0, "fix"), (0, "upstream/fix"), "tracks upstream/fix; push it", id="tracks-upstream"),
        pytest.param((0, "fix"), (0, "origin/fix"), "`fix` tracks origin/fix", id="tracks-origin"),
    ],
)
def test_branch(branch, tracking, expected):
    results = _audit(_machine(branch=branch, tracking=tracking))

    assert expected in results[7].finding


@pytest.mark.parametrize(
    ("overrides", "status", "finding", "fix"),
    [
        pytest.param(
            {},
            CheckStatus.OK,
            f"finished `success` in someone/airflow for cccccccccc: {RUN_URL}",
            (),
            id="passed",
        ),
        pytest.param(
            {"fork_run": (0, f"completed\tfailure\t{RUN_URL}")},
            CheckStatus.INFO,
            "finished `failure`",
            (),
            id="failed",
        ),
        pytest.param(
            {"fork_run": (0, f"in_progress\t\t{RUN_URL}")}, CheckStatus.OK, "is in_progress", (), id="running"
        ),
        pytest.param(
            {"fork_run": (0, "\t\t")},
            CheckStatus.FAIL,
            "has no `Tests (AMD)` run for your latest commit cccccccccc",
            ('git commit --allow-empty --only -m "Trigger CI"', "git push"),
            id="no-run",
        ),
        pytest.param(
            {"fork_run": (0, "\t\t")},
            CheckStatus.FAIL,
            "if you have just pushed, run the audit again in a minute",
            ('git commit --allow-empty --only -m "Trigger CI"', "git push"),
            id="no-run-retry-hint",
        ),
        pytest.param(
            {"fork_run": (0, f"completed\tstartup_failure\t{RUN_URL}")},
            CheckStatus.FAIL,
            "the `Tests (AMD)` run in someone/airflow for cccccccccc could not start, so no job ran",
            ('git commit --allow-empty --only -m "Trigger CI"', "git push"),
            id="startup-failure",
        ),
        pytest.param(
            {"pushed": (0, "d" * 40)}, CheckStatus.INFO, "not pushed to origin/my-change", (), id="not-pushed"
        ),
        pytest.param(
            {"pushed": (0, "d" * 40), "tracking_in_head": (1, ""), "head_in_tracking": (0, "")},
            CheckStatus.INFO,
            "your branch is behind origin/my-change; run `git pull --ff-only`",
            (),
            id="behind",
        ),
        pytest.param(
            {"pushed": (0, "d" * 40), "tracking_in_head": (1, ""), "head_in_tracking": (1, "")},
            CheckStatus.INFO,
            "your branch and origin/my-change have diverged",
            (),
            id="diverged",
        ),
        pytest.param(
            {"pushed": (0, "d" * 40), "tracking_in_head": (128, "", "fatal: bad object")},
            CheckStatus.INFO,
            "could not compare your branch with origin/my-change",
            (),
            id="compare-failed",
        ),
        pytest.param(
            {"fork_run": (1, "", "gh: HTTP 502")}, CheckStatus.INFO, "could not list", (), id="lookup-failed"
        ),
        pytest.param(
            {"head": (1, "")}, CheckStatus.INFO, "could not read the latest commit", (), id="no-head"
        ),
    ],
)
def test_fork_run(overrides, status, finding, fix):
    result = _audit(_machine(**overrides))[9]

    assert result.status == status
    assert finding in result.finding
    assert result.fix == fix


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"tracking": (0, "upstream/my-change")}, id="not-tracking-the-fork"),
        pytest.param({"branch": (0, "main")}, id="on-main"),
        pytest.param({"membership": (0, "")}, id="committer"),
        pytest.param({"repo": (1, "", "gh: Not Found (HTTP 404)")}, id="no-fork"),
    ],
)
def test_fork_run_not_checked(overrides):
    assert 9 not in _audit(_machine(**overrides))


def test_fork_run_reads_only_runs_that_fork_ci_counts():
    commands = []
    run = _runner(_machine())

    def recording_run(command):
        commands.append(tuple(command))
        return run(command)

    run_audit(run=recording_run, config=ENABLED, collaborators=frozenset(), idle_workflows=frozenset())

    (runs_query,) = [command for command in commands if "/runs?head_sha=" in " ".join(command)]
    assert runs_query[2].endswith("&per_page=100")
    assert 'select(.event == "push" or .event == "workflow_dispatch")' in runs_query[4]


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"workflow": (0, "disabled_manually")}, id="workflow-disabled"),
        pytest.param({"dispatch": PAUSED}, id="paused-by-github"),
    ],
)
def test_fork_run_offers_no_fix_while_the_fork_workflows_check_fails(overrides):
    results = _audit(_machine(fork_run=(0, "\t\t"), **overrides))

    assert results[5].status == CheckStatus.FAIL
    assert (results[9].status, results[9].fix) == (CheckStatus.FAIL, ())
    assert results[9].finding.endswith("; the commands are offered once `fork workflows` passes")


def test_run_tool_reports_a_missing_executable():
    result = run_tool(["breeze-audit-no-such-executable", "--version"])

    assert result.returncode == 127
    assert "breeze-audit-no-such-executable" in result.stderr


def test_missing_fork_fails():
    results = _audit(_machine(repo=(1, "", "gh: Not Found (HTTP 404)")))

    assert results[3].status == CheckStatus.FAIL
    assert results[3].finding == "someone/airflow does not exist"
    assert 5 not in results


def test_failed_fork_lookup_is_not_reported_as_a_wrong_fork():
    results = _audit(_machine(repo=(1, "", "HTTP 502: Bad Gateway")))

    assert results[3].status == CheckStatus.INFO
    assert results[3].finding.startswith("could not check someone/airflow")
    assert 5 not in results


def test_private_apache_member_is_gated_like_an_external_contributor():
    results = _audit(_machine(private_membership=(0, "active"), workflow=(0, "disabled_fork")))

    assert results[4].finding.startswith(
        f"you are a {Role.EXTERNAL.value}: your apache membership is private"
    )
    assert results[4].fix == ("gh api -X PUT orgs/apache/public_members/someone",)
    assert results[5].status == CheckStatus.FAIL
    assert results[5].fix == ("gh workflow enable ci-amd.yml -R someone/airflow",)


@pytest.mark.parametrize(
    ("membership", "status"),
    [
        pytest.param((0, ""), CheckStatus.INFO, id="committer"),
        pytest.param(NOT_A_MEMBER, CheckStatus.FAIL, id="external"),
        pytest.param((1, "", "HTTP 502: Bad Gateway"), CheckStatus.INFO, id="membership-not-checked"),
    ],
)
def test_fork_setup_matters_only_for_fork_ci(membership, status):
    results = _audit(
        _machine(
            membership=membership, remotes=(0, "origin\thttps://github.com/apache/airflow.git (fetch)\n")
        )
    )

    assert results[2].status == status
    assert results[3].status == status


def test_wrong_upstream_finding_does_not_print_credentials():
    remotes = (
        "origin\tgit@github.com:someone/airflow.git (fetch)\n"
        "upstream\thttps://someone:ghp_secret@github.com/someone-else/airflow.git (fetch)\n"
    )

    results = _audit(_machine(remotes=(0, remotes)))

    assert "ghp_secret" not in results[2].finding
    assert "https://github.com/someone-else/airflow.git" in results[2].finding

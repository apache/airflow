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
Checks behind `breeze ci audit`: is this checkout and fork set up for fork CI (AIP-120)?

Every check is read-only. A failing check offers the commands that fix it; `--fix` runs them after
confirmation. See "breeze ci audit" in dev/breeze/doc/ci/08_fork_ci_for_external_contributors.md.
"""

from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING

import yaml
from packaging.version import Version

from airflow_breeze.global_constants import APACHE_AIRFLOW_GITHUB_REPOSITORY, MIN_GH_VERSION
from airflow_breeze.utils.git_remotes import (
    GITHUB_REMOTE_URL,
    Remote,
    find_remote,
    find_remote_for_repo,
    parse_remotes,
)

if TYPE_CHECKING:
    from airflow_breeze.utils.fork_ci_gate import GateConfig

UPSTREAM_URL = f"https://github.com/{APACHE_AIRFLOW_GITHUB_REPOSITORY}.git"
CI_WORKFLOW_FILE = "ci-amd.yml"
# `..` is not allowed in a git ref name, so a dispatch to this ref can never start a run.
PROBE_REF = "breeze-ci-audit..probe"
# Commits a fork's main may lag behind upstream main before a sync is suggested.
MAX_FORK_MAIN_BEHIND = 200

Runner = Callable[[Sequence[str]], subprocess.CompletedProcess]


class CheckStatus(str, Enum):
    OK = "ok"
    FAIL = "fail"
    INFO = "info"


class Role(str, Enum):
    COMMITTER = "committer"
    COLLABORATOR = "collaborator"
    EXEMPTED = "exempted organisation member"
    PILOT = "fork CI pilot participant"
    EXTERNAL = "external contributor"
    UNKNOWN = "contributor whose apache membership could not be checked"


@dataclass(frozen=True)
class CheckResult:
    number: int
    name: str
    status: CheckStatus
    finding: str
    fix: tuple[str, ...] = ()


def run_tool(command: Sequence[str]) -> subprocess.CompletedProcess:
    """Run a command for the audit; a missing executable is a failed command, not a crash."""
    try:
        return subprocess.run(list(command), capture_output=True, text=True, check=False)
    except OSError as e:
        return subprocess.CompletedProcess(list(command), 127, stdout="", stderr=str(e))


def _ok(result: subprocess.CompletedProcess) -> bool:
    return result.returncode == 0


def _out(result: subprocess.CompletedProcess) -> str:
    return (result.stdout or "").strip()


def redact_url(url: str) -> str:
    """Drop the credentials an http(s) remote URL may carry, so a finding never prints a token."""
    return re.sub(r"^(https?://)[^@/]+@", r"\1", url)


def _fork_url(login: str, remotes: Sequence[Remote]) -> str:
    candidates = (
        find_remote(remotes, "origin"),
        find_remote_for_repo(remotes, APACHE_AIRFLOW_GITHUB_REPOSITORY),
        find_remote(remotes, "upstream"),
    )
    # Only the clone's own remotes decide: an SSH alias of an unrelated remote may select another
    # account's key, which cannot push to this fork.
    for remote in candidates:
        match = GITHUB_REMOTE_URL.match(remote.url) if remote is not None and remote.url else None
        if match:
            prefix = remote.url[: match.start("repo")]
            if not prefix.startswith(("http://", "https://")):
                return f"{prefix}{login}/airflow.git"
            break
    return f"https://github.com/{login}/airflow.git"


def _is_not_found(result: subprocess.CompletedProcess) -> bool:
    return "404" in (result.stderr or "") or "Not Found" in (result.stderr or "")


def is_public_apache_member(*, login: str, run: Runner) -> bool | None:
    """Whether ``login`` is a public apache member; None when the API call failed."""
    result = run(["gh", "api", f"orgs/apache/public_members/{login}"])
    if _ok(result):
        return True
    return False if _is_not_found(result) else None


def is_private_apache_member(*, run: Runner) -> bool:
    membership = run(["gh", "api", "user/memberships/orgs/apache", "--jq", ".state"])
    return _ok(membership) and _out(membership) == "active"


def get_role(*, login: str, run: Runner, config: GateConfig, collaborators: frozenset[str]) -> Role:
    # In the gate's order: a pilot entry gates a pull request whatever its author's role.
    if config.pilot_joined_at(login) is not None:
        return Role.PILOT
    # The gate only sees public membership: GitHub reports a private member's pull requests as
    # `CONTRIBUTOR`, so they are gated like an external contributor's.
    public_member = is_public_apache_member(login=login, run=run)
    if public_member:
        return Role.COMMITTER
    if login.casefold() in {c.casefold() for c in collaborators}:
        return Role.COLLABORATOR
    if config.is_allowlisted(login):
        return Role.EXEMPTED
    # A failed call must not make a committer look external: the fixes would then turn on fork CI
    # in their fork, and every push would run CI twice.
    return Role.UNKNOWN if public_member is None else Role.EXTERNAL


def fork_ci_required(role: Role, config: GateConfig) -> bool | None:
    """True when fork CI must be on, False when it must be off, None when either is fine."""
    if role == Role.PILOT:
        return True
    if role == Role.EXTERNAL:
        return True if config.enabled else None
    if role == Role.UNKNOWN:
        return None
    return False


def get_actions_problem(permissions_json: str, fork: str) -> str | None:
    """Why the fork's GitHub Actions settings keep `Tests (AMD)` from running, or None."""
    permissions = json.loads(permissions_json)
    if not permissions.get("enabled"):
        return f"GitHub Actions is disabled in {fork}, so `Tests (AMD)` never runs"
    if permissions.get("allowed_actions") != "all":
        return (
            f"{fork} limits the actions workflows may use (`{permissions.get('allowed_actions')}`); "
            "`Tests (AMD)` uses actions from other repositories, so it fails to start"
        )
    return None


def is_actions_paused_by_github(*, fork: str, run: Runner) -> bool | None:
    """
    Whether GitHub itself has paused GitHub Actions in ``fork``; None when the answer is unclear.

    The fork's settings still read as enabled then. A dispatch to a ref that does not exist tells
    the two apart: it fails with "Actions has been disabled" instead of "No ref found".
    """
    probe = run(
        [
            "gh",
            "api",
            f"repos/{fork}/actions/workflows/{CI_WORKFLOW_FILE}/dispatches",
            "-X",
            "POST",
            "-f",
            f"ref={PROBE_REF}",
        ]
    )
    output = f"{probe.stdout}{probe.stderr}"
    if "Actions has been disabled" in output:
        return True
    if "No ref found" in output:
        return False
    return None


def find_idle_fork_workflows(workflows_dir: Path) -> frozenset[str]:
    """
    Workflow files that only a schedule or another workflow's run starts.

    Fork CI runs on push, so in a fork these workflows only start runs that fork CI does not need.
    """
    idle = set()
    for path in workflows_dir.glob("*.y*ml"):
        workflow = yaml.safe_load(path.read_text())
        # YAML 1.1 reads an unquoted `on` key as True.
        triggers = workflow.get("on", workflow.get(True)) or []
        automatic = set([triggers] if isinstance(triggers, str) else triggers) - {"workflow_dispatch"}
        if automatic and automatic <= {"schedule", "workflow_run"}:
            idle.add(path.name)
    return frozenset(idle)


# Fixed text of the empty commit, so that `--fix` and the state comment's commands agree.
TRIGGER_CI_COMMIT = 'git commit --allow-empty --only -m "Trigger CI"'


# Only these events count for fork CI: a `pull_request` run inside the fork tests a merge that the
# contributor controls. Runs come newest first.
FORK_RUN_JQ = (
    '([.workflow_runs[] | select(.event == "push" or .event == "workflow_dispatch")][0] // {})'
    " | [.status, .conclusion, .html_url] | @tsv"
)


def compare_with_tracking(*, tracking: str, run: Runner) -> CheckResult:
    """Why the latest commit of this branch is not the one in ``tracking``."""
    ahead = run(["git", "merge-base", "--is-ancestor", tracking, "HEAD"])
    if ahead.returncode == 0:
        finding = f"your latest commit is not pushed to {tracking}; fork CI starts when you `git push`"
    else:
        behind = run(["git", "merge-base", "--is-ancestor", "HEAD", tracking])
        if behind.returncode == 0:
            finding = (
                f"your branch is behind {tracking}; run `git pull --ff-only`, then the audit again, "
                "to check the commit the pull request runs on"
            )
        elif (ahead.returncode, behind.returncode) == (1, 1):
            finding = (
                f"your branch and {tracking} have diverged, so `git push` is rejected; rebase your "
                f"branch onto {tracking}, or push it with `git push --force-with-lease` if it replaces "
                "that commit"
            )
        else:
            finding = f"could not compare your branch with {tracking}"
    return CheckResult(9, "fork run", CheckStatus.INFO, finding)


def check_fork_run(*, fork: str, tracking: str, run: Runner) -> CheckResult:
    """
    Whether the fork has a `Tests (AMD)` run for the latest commit of the current branch.

    A push starts no run while the workflow or GitHub Actions is off in the fork, and turning it on
    later does not start one for that push either, so the commit needs a new push.
    """
    head = run(["git", "rev-parse", "HEAD"])
    pushed = run(["git", "rev-parse", tracking])
    if not _ok(head) or not _ok(pushed):
        return CheckResult(9, "fork run", CheckStatus.INFO, "could not read the latest commit of this branch")
    sha = _out(head)
    if sha != _out(pushed):
        return compare_with_tracking(tracking=tracking, run=run)
    runs = run(
        [
            "gh",
            "api",
            f"repos/{fork}/actions/workflows/{CI_WORKFLOW_FILE}/runs?head_sha={sha}&per_page=100",
            "--jq",
            FORK_RUN_JQ,
        ]
    )
    if not _ok(runs):
        return CheckResult(
            9,
            "fork run",
            CheckStatus.INFO,
            f"could not list the `Tests (AMD)` runs of {fork}: {(runs.stderr or '').strip() or 'gh api failed'}",
        )
    status, conclusion, url = (_out(runs).split("\t") + ["", "", ""])[:3]
    if not status:
        return CheckResult(
            9,
            "fork run",
            CheckStatus.FAIL,
            f"{fork} has no `Tests (AMD)` run for your latest commit {sha[:10]}: a push made while the "
            "workflow or GitHub Actions was off in the fork starts no run, also after it is turned on; "
            "fix the checks above, then push a new commit; GitHub lists a run only a little after the "
            "push, so if you have just pushed, run the audit again in a minute",
            (TRIGGER_CI_COMMIT, "git push"),
        )
    if conclusion == "startup_failure":
        return CheckResult(
            9,
            "fork run",
            CheckStatus.FAIL,
            f"the `Tests (AMD)` run in {fork} for {sha[:10]} could not start, so no job ran; this is "
            f"usually the fork's GitHub Actions settings: fix the checks above, then push a new commit: {url}",
            (TRIGGER_CI_COMMIT, "git push"),
        )
    if status != "completed":
        return CheckResult(
            9, "fork run", CheckStatus.OK, f"`Tests (AMD)` is {status} in {fork} for {sha[:10]}: {url}"
        )
    return CheckResult(
        9,
        "fork run",
        CheckStatus.OK if conclusion == "success" else CheckStatus.INFO,
        f"`Tests (AMD)` finished `{conclusion}` in {fork} for {sha[:10]}: {url}",
    )


def run_audit(
    *, run: Runner, config: GateConfig, collaborators: frozenset[str], idle_workflows: frozenset[str]
) -> list[CheckResult]:
    results: list[CheckResult] = []

    gh_version = run(["gh", "--version"])
    if not _ok(gh_version):
        results.append(
            CheckResult(
                1, "gh", CheckStatus.FAIL, "`gh` is not installed", ("echo See https://cli.github.com",)
            )
        )
        return results
    version_match = re.search(r"gh version (\d+\.\d+\.\d+)", _out(gh_version))
    if version_match is None or Version(version_match.group(1)) < Version(MIN_GH_VERSION):
        results.append(
            CheckResult(1, "gh", CheckStatus.FAIL, f"`gh` is older than {MIN_GH_VERSION}; upgrade it")
        )
        return results
    user = run(["gh", "api", "user", "--jq", ".login"])
    if not _ok(user):
        results.append(
            CheckResult(1, "gh", CheckStatus.FAIL, "`gh` is not authenticated", ("gh auth login",))
        )
        return results
    login = _out(user)
    results.append(CheckResult(1, "gh", CheckStatus.OK, f"authenticated as {login}"))

    # The role decides whether the fork setup matters at all: a committer working from an
    # apache/airflow clone without a fork is fine while their pull requests run project CI.
    role = get_role(login=login, run=run, config=config, collaborators=collaborators)
    required = fork_ci_required(role, config)
    setup_status = CheckStatus.INFO if required is False or role == Role.UNKNOWN else CheckStatus.FAIL
    if required is False:
        setup_note = "; only needed for fork CI, which your pull requests do not use"
    elif role == Role.UNKNOWN:
        setup_note = "; only needed for fork CI, which committers do not use"
    else:
        setup_note = ""

    remotes = parse_remotes(_out(run(["git", "remote", "-v"])))
    upstream = find_remote(remotes, "upstream")
    apache = find_remote_for_repo(remotes, APACHE_AIRFLOW_GITHUB_REPOSITORY)
    origin = find_remote(remotes, "origin")
    fork_url = _fork_url(login, remotes)
    # Whether the remotes fix already adds or repoints `origin`, so the fork fix must not add it again.
    adds_origin = False
    if (
        upstream is not None
        and upstream.repo
        and upstream.repo.casefold() == APACHE_AIRFLOW_GITHUB_REPOSITORY
    ):
        if origin is not None and origin.repo and origin.repo.casefold() == APACHE_AIRFLOW_GITHUB_REPOSITORY:
            results.append(
                CheckResult(
                    2,
                    "remotes",
                    setup_status,
                    f"`origin` points at apache/airflow; it should be your fork{setup_note}",
                    (f"git remote set-url origin {fork_url}",),
                )
            )
            adds_origin = True
        else:
            results.append(CheckResult(2, "remotes", CheckStatus.OK, "`upstream` is apache/airflow"))
    elif apache is not None and upstream is None:
        fix = [f"git remote rename {apache.name} upstream"]
        if apache.name == "origin":
            fix.append(f"git remote add origin {fork_url}")
            adds_origin = True
        results.append(
            CheckResult(
                2,
                "remotes",
                setup_status,
                f"apache/airflow is the remote `{apache.name}`; Airflow's convention is `upstream`{setup_note}",
                tuple(fix),
            )
        )
    elif upstream is not None:
        results.append(
            CheckResult(
                2,
                "remotes",
                CheckStatus.FAIL,
                f"`upstream` points at {redact_url(upstream.url)}, not apache/airflow",
                (f"git remote set-url upstream {UPSTREAM_URL}",),
            )
        )
    else:
        results.append(
            CheckResult(
                2,
                "remotes",
                CheckStatus.FAIL,
                "no `upstream` remote pointing at apache/airflow",
                (f"git remote add upstream {UPSTREAM_URL}",),
            )
        )

    fork = origin.repo if origin is not None and origin.repo else None
    fork_ok = False
    if fork is None or fork.casefold() == APACHE_AIRFLOW_GITHUB_REPOSITORY:
        results.append(
            CheckResult(
                3,
                "fork",
                setup_status,
                f"no `origin` remote pointing at your fork of apache/airflow{setup_note}",
                (
                    f"gh repo fork {APACHE_AIRFLOW_GITHUB_REPOSITORY} --remote=false",
                    *(() if adds_origin else (f"git remote add origin {fork_url}",)),
                ),
            )
        )
    else:
        repo_info = run(
            ["gh", "api", f"repos/{fork}", "--jq", "{owner: .owner.login, parent: .parent.full_name}"]
        )
        info = json.loads(_out(repo_info)) if _ok(repo_info) else None
        if info is None and _is_not_found(repo_info):
            results.append(
                CheckResult(
                    3,
                    "fork",
                    setup_status,
                    f"{fork} does not exist{setup_note}",
                    (f"gh repo fork {APACHE_AIRFLOW_GITHUB_REPOSITORY} --remote=false",),
                )
            )
        elif info is None:
            results.append(
                CheckResult(
                    3,
                    "fork",
                    CheckStatus.INFO,
                    f"could not check {fork}: {(repo_info.stderr or '').strip() or 'gh api failed'}",
                )
            )
        elif (info.get("parent") or "").casefold() != APACHE_AIRFLOW_GITHUB_REPOSITORY:
            results.append(
                CheckResult(3, "fork", CheckStatus.FAIL, f"{fork} is not a fork of apache/airflow")
            )
        elif (info.get("owner") or "").casefold() != login.casefold():
            results.append(CheckResult(3, "fork", CheckStatus.FAIL, f"{fork} is not owned by {login}"))
        else:
            fork_ok = True
            results.append(CheckResult(3, "fork", CheckStatus.OK, f"{fork} is your fork of apache/airflow"))

    if role == Role.EXTERNAL and is_private_apache_member(run=run):
        results.append(
            CheckResult(
                4,
                "role",
                CheckStatus.INFO,
                f"you are a {role.value}: your apache membership is private, so the gate cannot see it; "
                "make it public, or ask to be added to [allowlist] in .github/fork-ci-gate.toml",
                (f"gh api -X PUT orgs/apache/public_members/{login}",),
            )
        )
    else:
        results.append(CheckResult(4, "role", CheckStatus.INFO, f"you are a {role.value}"))

    if fork_ok and fork is not None:
        workflow = run(["gh", "api", f"repos/{fork}/actions/workflows/{CI_WORKFLOW_FILE}", "--jq", ".state"])
        state = _out(workflow) if _ok(workflow) else "missing" if _is_not_found(workflow) else None
        # Only the fork's owner can read these settings, and the audit runs as the owner.
        actions = run(["gh", "api", f"repos/{fork}/actions/permissions"]) if required is True else None
        actions_problem = (
            get_actions_problem(_out(actions), fork) if actions is not None and _ok(actions) else None
        )
        # An enabled workflow still never runs while Actions is off or limited, so this fix goes first.
        allow_actions: tuple[str, ...] = (
            (f"gh api -X PUT repos/{fork}/actions/permissions -F enabled=true -f allowed_actions=all",)
            if actions_problem
            else ()
        )
        if state is None:
            not_checked = f"could not check `Tests (AMD)` in {fork}: {(workflow.stderr or '').strip() or 'gh api failed'}"
            results.append(
                CheckResult(
                    5, "fork workflows", CheckStatus.FAIL, f"{actions_problem}; {not_checked}", allow_actions
                )
                if actions_problem
                else CheckResult(5, "fork workflows", CheckStatus.INFO, not_checked)
            )
        elif required is True and state != "active":
            enable: tuple[str, ...] = (f"gh workflow enable {CI_WORKFLOW_FILE} -R {fork}",)
            if state == "missing":
                enable = (f"gh repo sync {fork} --branch main", *enable)
            finding = f"`Tests (AMD)` is {state} in {fork}; enable it"
            if actions_problem:
                finding += f"; also, {actions_problem}"
            results.append(
                CheckResult(5, "fork workflows", CheckStatus.FAIL, finding, (*allow_actions, *enable))
            )
        elif actions is not None and not _ok(actions):
            results.append(
                CheckResult(
                    5,
                    "fork workflows",
                    CheckStatus.INFO,
                    f"could not check the GitHub Actions settings of {fork}: "
                    f"{(actions.stderr or '').strip() or 'gh api failed'}",
                )
            )
        elif actions_problem:
            results.append(
                CheckResult(
                    5,
                    "fork workflows",
                    CheckStatus.FAIL,
                    actions_problem,
                    allow_actions,
                )
            )
        elif required is None:
            results.append(
                CheckResult(
                    5,
                    "fork workflows",
                    CheckStatus.INFO,
                    f"`Tests (AMD)` is {state} in {fork}; "
                    + (
                        "whether you need fork CI depends on your apache membership"
                        if role == Role.UNKNOWN
                        else "fork CI is not required yet"
                    ),
                )
            )
        else:
            paused = is_actions_paused_by_github(fork=fork, run=run) if required is True else False
            if paused:
                results.append(
                    CheckResult(
                        5,
                        "fork workflows",
                        CheckStatus.FAIL,
                        f"GitHub has paused GitHub Actions in {fork}, so `Tests (AMD)` never runs "
                        "although the settings allow it; turn it back on from the banner on the fork's "
                        "Actions page",
                        (f"echo Open https://github.com/{fork}/actions and enable the workflows",),
                    )
                )
            elif paused is None:
                results.append(
                    CheckResult(
                        5,
                        "fork workflows",
                        CheckStatus.INFO,
                        f"`Tests (AMD)` is {state} in {fork}, but could not check whether GitHub "
                        "has paused GitHub Actions there",
                    )
                )
            else:
                results.append(
                    CheckResult(5, "fork workflows", CheckStatus.OK, f"`Tests (AMD)` is {state} in {fork}")
                )

        compare = run(
            [
                "gh",
                "api",
                f"repos/{APACHE_AIRFLOW_GITHUB_REPOSITORY}/compare/{fork.split('/')[0]}:main...main",
                "--jq",
                ".ahead_by",
            ]
        )
        behind = int(_out(compare)) if _ok(compare) and _out(compare).isdigit() else None
        if behind is None:
            results.append(
                CheckResult(6, "fork main", CheckStatus.INFO, "could not compare your fork's main")
            )
        elif behind > MAX_FORK_MAIN_BEHIND:
            results.append(
                CheckResult(
                    6,
                    "fork main",
                    CheckStatus.FAIL,
                    f"your fork's main is {behind} commits behind apache/airflow",
                    (f"gh repo sync {fork} --branch main",),
                )
            )
        else:
            results.append(
                CheckResult(6, "fork main", CheckStatus.OK, f"{behind} commits behind apache/airflow")
            )

    idle_result = None
    if fork_ok and fork is not None and required is True:
        listed = run(
            [
                "gh",
                "api",
                f"repos/{fork}/actions/workflows",
                "--paginate",
                "--jq",
                '.workflows[] | select(.state == "active") | .path',
            ]
        )
        if not _ok(listed):
            idle_result = CheckResult(
                8,
                "idle fork workflows",
                CheckStatus.INFO,
                f"could not list the workflows of {fork}: {(listed.stderr or '').strip() or 'gh api failed'}",
            )
        else:
            active = {path.rsplit("/", 1)[-1] for path in _out(listed).splitlines()}
            to_disable = sorted(active & idle_workflows)
            idle_result = (
                CheckResult(
                    8,
                    "idle fork workflows",
                    CheckStatus.FAIL,
                    f"{fork} has workflows that start only on a schedule or after another workflow, so "
                    "every run they start there is wasted; GitHub pauses GitHub Actions in forks that "
                    "waste runs",
                    tuple(f"gh workflow disable {name} -R {fork}" for name in to_disable),
                )
                if to_disable
                else CheckResult(
                    8,
                    "idle fork workflows",
                    CheckStatus.OK,
                    f"no workflow in {fork} starts runs that fork CI does not need",
                )
            )

    branch = _out(run(["git", "rev-parse", "--abbrev-ref", "HEAD"]))
    tracking = run(["git", "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"])
    if branch in ("main", "HEAD", ""):
        finding = "create a branch for your change; pull requests from your fork's main are hard to update"
    elif not _ok(tracking):
        finding = f"`{branch}` has no upstream; push it with `git push -u origin {branch}`"
    elif not _out(tracking).startswith("origin/"):
        finding = (
            f"`{branch}` tracks {_out(tracking)}; push it to your fork with `git push -u origin {branch}`"
        )
    else:
        finding = f"`{branch}` tracks {_out(tracking)}"
    results.append(CheckResult(7, "branch", CheckStatus.INFO, finding))
    if idle_result is not None:
        results.append(idle_result)
    if (
        fork_ok
        and fork is not None
        and required is True
        and branch not in ("main", "HEAD", "")
        and _ok(tracking)
        and _out(tracking).startswith("origin/")
    ):
        fork_run = check_fork_run(fork=fork, tracking=_out(tracking), run=run)
        # A new push starts no run while check 5 fails, and `--fix` may be declined for it.
        if fork_run.fix and any(r.number == 5 and r.status == CheckStatus.FAIL for r in results):
            fork_run = replace(
                fork_run,
                finding=f"{fork_run.finding}; the commands are offered once `fork workflows` passes",
                fix=(),
            )
        results.append(fork_run)
    return results

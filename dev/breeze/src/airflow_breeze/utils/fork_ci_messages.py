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
Texts the fork CI reconciler posts on pull requests (AIP-120).

All wording lives here so it can be reviewed in one place. Texts must say that CI is free for the
contributor and finite for the project, must not characterise the recipient, and must give the
exact command to run.

Part of the fork CI gate: a pull request whose CI runs in the contributor's fork and changes
this file is closed by the fork CI monitor. See "Gate protection" in
dev/breeze/doc/ci/08_fork_ci_for_external_contributors.md.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import NamedTuple

STATUS_CONTEXT = "Fork CI / Tests (AMD)"
# Each job of the fork run is reported under this prefix. Job names come from the contributor's
# workflow, so the prefix keeps them from posting STATUS_CONTEXT, CANCELLED_JOBS_CONTEXT,
# CI_PASSED_CONTEXT or CI_RUN_STARTED_CONTEXT.
JOB_STATUS_CONTEXT_PREFIX = "Fork CI job / "
# The fork run's cancelled jobs, as one status rather than one each: a run cancelled by a newer push
# or a failing job cancels dozens of jobs at once.
CANCELLED_JOBS_CONTEXT = "Fork CI / Cancelled jobs"
JOB_NAME_MAX_LENGTH = 100
# The check the "Require CI on main" ruleset requires before a pull request can (auto-)merge. Project
# CI's gate job reports it; for a gated pull request, which never runs project CI, the reconciler
# reports it from the fork run.
CI_PASSED_CONTEXT = "CI passed"
CI_PASSED_REVOKED_DESCRIPTION = "Fork CI result no longer trusted for this commit"
# Replaces a fork `success` until project CI has passed, on a pull request that has or waits for
# `use project ci`.
CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION = "Waiting for project CI (use project ci)"
CI_PASSED_PROJECT_DESCRIPTION = "Project CI passed for this commit"
# A failure rather than a missing status, which GitHub shows as waiting, on a gated pull request whose
# fork result cannot count: it changes CI-defining files, or shares its head commit with a gated pull
# request to another base. It stays until a maintainer adds `use project ci` or the author pushes.
CI_PASSED_CHANGES_CI_DESCRIPTION = "Changes CI files: a maintainer adds `use project ci` after review"
CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTION = "Needs project CI: a maintainer adds `use project ci` after review"
CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTIONS = (
    CI_PASSED_CHANGES_CI_DESCRIPTION,
    CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTION,
)
# Posted by the monitor over project CI's own `CI passed` check of an approved pull request whose latest
# green project CI run tested a base branch commit that is too old to merge on: 300 or more commits
# behind, or older than the merge of the newest pull request labelled `must rebase`. GitHub requires
# both a check run and a status of one required name to pass, so the failing status blocks the merge.
CI_PASSED_STALE_PREFIX = "Author's turn: rebase onto main and push - "
CI_PASSED_STALE_DOCS_URL = (
    "https://github.com/apache/airflow/blob/main/contributing-docs/18_contribution_workflow.rst"
    "#when-ci-passed-asks-to-rebase"
)
# Replaces that failure when the head commit no longer needs project CI and its fork run is not green.
CI_PASSED_WAITING_FORK_CI_DESCRIPTION = "Waiting for fork CI to pass for this commit"
# Also required by the merge rulesets, so GitHub lists it as expected and waiting on every pull
# request from the moment it is pushed. The reconciler reports it, linking the run: for a gated pull
# request once the fork has a run for the head commit, for any other once project CI has one.
CI_RUN_STARTED_CONTEXT = "CI run started"
CI_RUN_STARTED_DESCRIPTION = "CI runs in the contributor's fork - details open the run"
CI_RUN_STARTED_PROJECT_DESCRIPTION = "Project CI runs in apache/airflow - details open the run"
# From this many commits behind the base branch commit a fork run tested with, `CI passed` is withheld
# until the branch is rebased. A run that tested the head commit as it is, not merged with the base
# branch, also gets none when the base branch has since changed a file the pull request changes.
# 300 commits of main span a median of about nine days, so a green pull request is rarely asked to
# rebase while it waits a week for review.
MAX_BEHIND_COMMITS = 300
# Overlapping files named in the state comment; the marker keeps them all.
OVERLAP_LISTED = 10
MARKER_PREFIX = "<!-- fork-ci-gate: "
MARKER_PATTERN = re.compile(r"<!-- fork-ci-gate: (?P<payload>.*?) -->")
# Texts on pull requests are for their authors, so they link the contributor documentation; it links
# the design document for maintainers.
CONTRIBUTION_WORKFLOW_URL = (
    "https://github.com/apache/airflow/blob/main/contributing-docs/18_contribution_workflow.rst"
)
CONTRIBUTING_URL = f"{CONTRIBUTION_WORKFLOW_URL}#ci-in-your-fork"
TARGET_BRANCH_FAILURE_URL = f"{CONTRIBUTION_WORKFLOW_URL}#when-fork-ci-fails-in-code-you-did-not-change"
OPEN_PR_LIMIT_URL = (
    "https://github.com/apache/airflow/blob/main/contributing-docs/32_open_pull_request_limit.rst"
)
WHY_AUTOMATED_URL = (
    "https://github.com/apache/airflow/blob/main/contributing-docs/25_maintainer_pr_triage.md"
    "#why-the-first-pass-is-automated"
)

FOOTER = (
    "\n\n---\n"
    "_This comment was posted automatically by the fork CI monitor from templates drafted with an "
    "AI-assisted tool, so it may contain mistakes. An Apache Airflow maintainer, a real person, "
    "reviews every pull request before it is merged. "
    f"[Why the first pass is automated]({WHY_AUTOMATED_URL})._"
)

WHY_FORK_CI = (
    "Pull requests from contributors run their CI in the contributor's own fork. GitHub Actions is free "
    "and has no minute limit on public forks, while the CI capacity of the Apache Software Foundation "
    "is shared by every ASF project and is finite."
)


@dataclass(frozen=True)
class BaseCheck:
    """
    The base a green fork run tested, compared with the base branch when the run turned green.

    :param sha: the base branch commit the run tested the head commit merged with; for a run that
        tested the head commit as it is, the merge base of the head commit and the base branch.
    :param behind: commits on the base branch since ``sha``.
    :param overlap: paths that both the pull request and the base branch since ``sha`` change;
        None when GitHub listed too many changed files on either side to tell. Not checked for a
        merged run, which tested the base branch's changes until ``sha`` with the pull request.
    :param merged: whether the run tested the head commit merged with ``sha``, as project CI does.
    :param stale: why ``sha`` is now too old to merge on, judged again on every run as ``main`` moves;
        None while it is not. Not kept in the marker.
    """

    sha: str
    behind: int
    overlap: tuple[str, ...] | None = ()
    merged: bool = False
    stale: str | None = None

    @property
    def is_current(self) -> bool:
        """Whether the run tested close enough to the merged result for `CI passed`."""
        return self.stale is None and self.behind < MAX_BEHIND_COMMITS and (self.merged or self.overlap == ())


@dataclass(frozen=True)
class Marker:
    state: str
    sha: str
    since: datetime
    # Set when the head commit's fork CI turned green and its base could be compared.
    base: BaseCheck | None = None
    # The completed fork run (``<run id>:<attempt>:<conclusion>:<passed jobs>``) whose jobs are all
    # reported.
    jobs: str | None = None
    # The fork run (``<run id>:<attempt>``) whose failed jobs the comment lists.
    failed_run: str | None = None
    # Set only by a reconciler that ran the gate protection check for this head commit, so a
    # marker written before that check existed, or while it did not apply, never counts as one.
    gate_checked: bool = False
    # Whether the head commit changes CI-defining files against the base; None when not listed.
    changes_ci: bool | None = None
    # The first ``MAX_LISTED_CI_FILES`` of those files and how many more there are, kept so that later
    # runs show them without listing the files again; None when not listed.
    ci_files: tuple[str, ...] | None = None
    ci_files_more: int = 0


def render_marker(marker: Marker) -> str:
    data: dict[str, object] = {"state": marker.state, "sha": marker.sha, "since": marker.since.isoformat()}
    if marker.base is not None:
        base: dict[str, object] = {
            "sha": marker.base.sha,
            "behind": marker.base.behind,
            "overlap": None if marker.base.overlap is None else list(marker.base.overlap),
        }
        if marker.base.merged:
            base["merged"] = True
        data["base"] = base
    if marker.jobs is not None:
        data["jobs"] = marker.jobs
    if marker.failed_run is not None:
        data["failed_run"] = marker.failed_run
    if marker.gate_checked:
        data["gate_checked"] = True
    if marker.changes_ci is not None:
        data["changes_ci"] = marker.changes_ci
    if marker.ci_files is not None:
        data["ci_files"] = list(marker.ci_files)
    if marker.ci_files_more:
        data["ci_files_more"] = marker.ci_files_more
    # File names are the contributor's: `-->` or `--!>` in one would end the HTML comment. JSON has
    # `>` only inside strings, where the escape decodes back to it.
    payload = json.dumps(data, sort_keys=True).replace(">", "\\u003e")
    return f"{MARKER_PREFIX}{payload} -->"


def parse_marker(body: str) -> Marker | None:
    """Return the marker of a comment, None when it has none; raise ValueError when it is malformed."""
    match = MARKER_PATTERN.search(body)
    if match is None:
        return None
    try:
        data = json.loads(match.group("payload"))
        # A marker written before the base was checked carries only "behind"; its base is checked again.
        base = data.get("base")
        ci_files = data.get("ci_files")
        ci_files_more = data.get("ci_files_more")
        return Marker(
            state=data["state"],
            sha=data["sha"],
            since=datetime.fromisoformat(data["since"]),
            base=None
            if base is None
            else BaseCheck(
                sha=base["sha"],
                behind=base["behind"],
                overlap=None if base["overlap"] is None else tuple(base["overlap"]),
                merged=base.get("merged") is True,
            ),
            jobs=data.get("jobs"),
            failed_run=data.get("failed_run"),
            gate_checked=data.get("gate_checked") is True,
            changes_ci=data["changes_ci"] if isinstance(data.get("changes_ci"), bool) else None,
            ci_files=tuple(ci_files)
            if isinstance(ci_files, list) and all(isinstance(path, str) for path in ci_files)
            else None,
            ci_files_more=ci_files_more
            if isinstance(ci_files_more, int) and not isinstance(ci_files_more, bool) and ci_files_more > 0
            else 0,
        )
    except (json.JSONDecodeError, KeyError, TypeError, ValueError) as e:
        raise ValueError(f"Malformed fork CI marker: {match.group(0)!r}") from e


def fork_actions_url(fork: str) -> str:
    return f"https://github.com/{fork}/actions/workflows/ci-amd.yml"


class Owner(str, Enum):
    """Whose turn a gated pull request is. Every fork CI text on a pull request opens with one of these."""

    AUTHOR = "Author's turn"
    MAINTAINERS = "Maintainers' turn"
    NOBODY = "No action needed"


@dataclass(frozen=True)
class Turn:
    """
    Whose turn a pull request is and what each side does next.

    The texts are ``str.format`` templates over ``fork``, ``sha`` (of the head commit), ``base_ref``,
    ``rebase_reason`` and ``project_ci_reason``.

    :param action: follows the owner in the comment's first line and in the `Fork CI / Tests (AMD)`
        description. The reconciler reads the state back from that description, so the action is plain
        text, not a template.
    :param more: shown first under "More" in the comment.
    :param runs_in_fork: CI of the pull request runs in the fork, so "More" says why.
    """

    owner: Owner
    action: str
    author: str
    maintainers: str
    more: str = ""
    runs_in_fork: bool = True

    def build_headline(self) -> str:
        return f"{self.owner.value}: {self.action}"


class TurnCase(NamedTuple):
    """
    What decides the turn besides the state.

    :param state: a reconciler state, or ``startup_failure`` for a failed run that never started and
        ``cancelled`` for a failed run that was cancelled.
    :param author_draft: the pull request is a draft its author made, green or needing project CI.
    :param rebase: the pull request is green, but its tested base is too old for `CI passed`.
    """

    state: str
    author_draft: bool = False
    rebase: bool = False


def _build_bash_block(*lines: str) -> str:
    return "```bash\n" + "\n".join(lines) + "\n```"


_ENABLE_WORKFLOW = ("gh repo sync {fork} --branch main", "gh workflow enable ci-amd.yml -R {fork}")
_PUSH_NEW_COMMIT = ('git commit --allow-empty --only -m "Trigger CI"', "git push")
_REBASE = ("git fetch upstream", "git rebase upstream/{base_ref}", "git push --force-with-lease")
_ENABLE_IN_BROWSER = (
    "*(Or in your browser: open `https://github.com/{fork}/actions` and click 'Enable workflows')*"
)
_AUDIT = (
    "`breeze ci audit` checks the rest of your local and fork setup, and whether your latest commit has "
    "a run in your fork. Without Breeze installed, `uv run --project dev/breeze --locked breeze ci audit` "
    "runs it from the root of your checkout."
)
# Keyed by the marker's `changes_ci`: False when the head commit changes no CI files but is shared with
# a gated pull request to another base.
_PROJECT_CI_REASONS = {
    True: "This pull request changes CI files, the files that decide which CI jobs run and where: "
    "`.github/` (except files such as templates and `CODEOWNERS`), the breeze sources, the breeze "
    "installation and `scripts/ci/prek/`. A run in your fork would use those changed files, so its "
    "result cannot verify them.",
    False: "Another pull request to a different base branch has the same head commit, and the commit can "
    "hold only one fork CI result, so fork CI cannot verify either of them.",
}
_FORK_JOB_CHECKS_FOR_INFORMATION = "If your fork runs CI, its job checks show here for information only."
_AT_THE_LIMIT = (
    "GitHub refuses to mark a pull request ready while you are at the [limit of open pull requests]"
    f"({OPEN_PR_LIMIT_URL}): close or finish one of your other open pull requests first."
)
_FREE_A_SLOT_TO_MARK_READY = (
    "Drafts do not count towards the limit of open pull requests, so marking one ready needs a free slot. "
    "A maintainer cannot mark it ready for you either."
)
_MARK_READY_ACTION = "mark it ready for review"
_REBASE_ACTION = "rebase and push"
_ENABLE_ACTION = "enable CI in your fork"
_PUSH_ACTION = "push a new commit"
_REMOVE_GATE_CHANGE_ACTION = "remove the change to the fork CI gate"
_ENABLE_THEN_REOPEN_ACTION = f"{_ENABLE_ACTION}, then reopen"
_SYNC_MAIN = "Sync your fork's `main` so that it has the current version of the workflow"
_SYNC_ENABLE_AND_PUSH = (
    f"{_SYNC_MAIN}, enable the workflow, then push a new commit to start a run:\n\n"
    + _build_bash_block(*_ENABLE_WORKFLOW, *_PUSH_NEW_COMMIT)
)
_CHECK_BYPASS_RUN_ACTION = "check the project CI run that should not have run"
_UNTIL_GREEN = "Nothing to do until CI is green."
_UNTIL_FORK_RUN = "Nothing to do until CI has run in the fork."
_WHILE_DRAFT = "Nothing to do while it is a draft."

TURNS = {
    TurnCase("setup_required"): Turn(
        Owner.AUTHOR,
        _ENABLE_ACTION,
        author="CI for this pull request runs in your fork, where the `Tests (AMD)` workflow is not "
        "enabled. " + _SYNC_ENABLE_AND_PUSH,
        maintainers=_UNTIL_FORK_RUN,
        more=f"{_ENABLE_IN_BROWSER}\n\nA push made before the workflow was enabled starts no run. {_AUDIT}",
    ),
    TurnCase("awaiting_push"): Turn(
        Owner.AUTHOR,
        _PUSH_ACTION,
        author="CI is enabled in your fork, but it has not run for `{sha}`, the latest commit of this "
        "pull request. Push a new commit to start it:\n\n" + _build_bash_block(*_PUSH_NEW_COMMIT),
        maintainers=_UNTIL_FORK_RUN,
        more="If you already pushed, verify in your fork's Actions tab that workflows are not disabled "
        "by GitHub's fork banner.",
    ),
    TurnCase("running"): Turn(
        Owner.NOBODY,
        "CI is running in the fork",
        author="CI for `{sha}` is running in your fork. Nothing to do until it finishes.",
        maintainers=_UNTIL_GREEN,
    ),
    TurnCase("failed"): Turn(
        Owner.AUTHOR,
        "fix the failed jobs",
        author="CI for `{sha}` failed in your fork. Fix the failures and push again. A failure in code you "
        "did not change can also come from a flaky test or from `{base_ref}`. Re-running the failed jobs "
        "helps with a flaky test, but not with a failure from `{base_ref}`, because the re-run tests the "
        "same commit of `{base_ref}` again: once `{base_ref}` is fixed, merge it or rebase on it, and push.",
        maintainers=_UNTIL_GREEN,
        more=f"[When fork CI fails in code you did not change]({TARGET_BRANCH_FAILURE_URL}) shows how to "
        "tell whether a failure comes from `{base_ref}`.",
    ),
    # A cancelled run did not fail: someone, or GitHub, stopped it before it finished, so there is
    # nothing to fix.
    TurnCase("cancelled"): Turn(
        Owner.AUTHOR,
        "re-run or push",
        author="The `Tests (AMD)` run for `{sha}` in your fork was cancelled before it finished, so it has "
        "no result. Re-run its cancelled jobs, or push a new commit to start a new run.",
        maintainers=_UNTIL_GREEN,
    ),
    # A run that fails to start has no jobs and no log: GitHub rejected the workflow before running it,
    # which the "failed" texts, asking to fix the failures, do not explain.
    TurnCase("startup_failure"): Turn(
        Owner.AUTHOR,
        "check your fork's Actions settings",
        author="GitHub could not start the `Tests (AMD)` run for `{sha}` in your fork, so no job ran. This "
        "usually means that your fork's Actions settings block the workflow: under **Settings > Actions > "
        "General** in your fork, GitHub Actions must be enabled and allow all actions and reusable "
        "workflows. Fix that, then push a new commit:\n\n" + _build_bash_block(*_PUSH_NEW_COMMIT),
        maintainers=_UNTIL_GREEN,
        more="The same settings from the command line:\n\n"
        + _build_bash_block(
            "gh api -X PUT repos/{fork}/actions/permissions -F enabled=true -f allowed_actions=all"
        )
        + "\n\nIf the settings are right, the workflow file may be invalid. The run page in your fork "
        "shows GitHub's error.",
    ),
    TurnCase("green"): Turn(
        Owner.MAINTAINERS,
        "review",
        author="CI passed in your fork. Nothing to do until a maintainer reviews.",
        maintainers="Review this pull request. Fork CI passed for `{sha}`, its latest commit.",
    ),
    TurnCase("green", rebase=True): Turn(
        Owner.AUTHOR,
        _REBASE_ACTION,
        author="CI passed in your fork, but it does not count for merging: {rebase_reason}. Rebase and "
        "push to run it again:\n\n" + _build_bash_block(*_REBASE),
        maintainers="You can review now. It can merge once fork CI is green for the rebased branch.",
    ),
    TurnCase("green", author_draft=True): Turn(
        Owner.AUTHOR,
        _MARK_READY_ACTION,
        author="CI passed in your fork. Maintainers do not review drafts, so mark this pull request ready "
        f"for review when it is. {_AT_THE_LIMIT}",
        maintainers=_WHILE_DRAFT,
        more=_FREE_A_SLOT_TO_MARK_READY,
    ),
    TurnCase("green", author_draft=True, rebase=True): Turn(
        Owner.AUTHOR,
        _REBASE_ACTION,
        author="CI passed in your fork, but it does not count for merging: {rebase_reason}. Rebase and "
        "push to run it again, then mark this pull request ready for review when it is:\n\n"
        + _build_bash_block(*_REBASE),
        maintainers=_WHILE_DRAFT,
        more=f"{_AT_THE_LIMIT} {_FREE_A_SLOT_TO_MARK_READY}",
    ),
    TurnCase("needs_project_ci"): Turn(
        Owner.MAINTAINERS,
        "review and add `use project ci`",
        author="{project_ci_reason} Nothing to do: a maintainer reviews this pull request and moves it to "
        f"project CI with the `use project ci` label. {_FORK_JOB_CHECKS_FOR_INFORMATION}",
        maintainers="Review this pull request. If it is fine, add the `use project ci` label. "
        "The monitor checks authorization and starts eligible project CI on its next run.",
    ),
    TurnCase("needs_project_ci", author_draft=True): Turn(
        Owner.AUTHOR,
        _MARK_READY_ACTION,
        author="{project_ci_reason} Maintainers do not review drafts, so mark this pull request ready for "
        "review when it is. A maintainer then reviews it and moves it to project CI with the "
        f"`use project ci` label. {_FORK_JOB_CHECKS_FOR_INFORMATION} {_AT_THE_LIMIT}",
        maintainers=_WHILE_DRAFT,
        more=_FREE_A_SLOT_TO_MARK_READY,
    ),
    TurnCase("released"): Turn(
        Owner.NOBODY,
        "moved to project CI",
        author="A maintainer moved this pull request to project CI with the `use project ci` label, so its "
        "CI runs in apache/airflow. The monitor starts eligible project CI without another push.",
        maintainers="The monitor starts eligible project CI. If the original run is unavailable, "
        "a new push or closing and reopening the pull request can start it.",
        runs_in_fork=False,
    ),
    TurnCase("ungated"): Turn(
        Owner.NOBODY,
        "the base branch uses project CI",
        author="The base branch `{base_ref}` does not use fork CI, so CI for this pull request runs in "
        "apache/airflow. If it has not started for `{sha}`, push a new commit to start it:\n\n"
        + _build_bash_block(*_PUSH_NEW_COMMIT),
        maintainers="Closing and reopening this pull request starts project CI too.",
        runs_in_fork=False,
    ),
    TurnCase("closed"): Turn(
        Owner.AUTHOR,
        _ENABLE_THEN_REOPEN_ACTION,
        author="This pull request was closed because CI did not run in your fork in time. To continue, "
        "make sure the `Tests (AMD)` workflow is enabled in your fork, reopen this pull request, then "
        "push a new commit. The closing comment below has the commands.",
        maintainers="Nothing to do.",
    ),
    TurnCase("gate_modified"): Turn(
        Owner.AUTHOR,
        _REMOVE_GATE_CHANGE_ACTION,
        author="This pull request was closed because it changes the fork CI gate, which decides where its "
        "own CI runs. If that was not intended, push a commit that removes the change, then reopen this "
        "pull request. Do not force-push while it is closed: GitHub cannot reopen a pull request whose "
        "branch was force-pushed.",
        maintainers="If the gate change is wanted, add the `use project ci` label, then reopen this pull "
        "request. Reopened without the label, it is closed again.",
        more="The closing comment below says which files make up the gate.",
    ),
    TurnCase("gate_bypassed"): Turn(
        Owner.MAINTAINERS,
        _CHECK_BYPASS_RUN_ACTION,
        author="Nothing to do. This pull request was closed because project CI ran for it although its CI "
        "runs in your fork. Only a maintainer can reopen it: if you reopen it yourself, it is closed again.",
        maintainers="Check the run linked under More. To continue with this pull request, add the "
        "`use project ci` label, then reopen it.",
    ),
}


def find_turn_case(
    state: str,
    *,
    author_draft: bool = False,
    startup_failure: bool = False,
    cancelled: bool = False,
    base: BaseCheck | None = None,
) -> TurnCase:
    """
    Pick the turn of a pull request in a state.

    :param author_draft: the pull request is a draft its author made.
    :param startup_failure: the fork run of a failed state did not start.
    :param cancelled: the fork run of a failed state was cancelled.
    :param base: the base a green fork run tested, None when it could not be compared.
    """
    if state == "failed" and startup_failure:
        return TurnCase("startup_failure")
    if state == "failed" and cancelled:
        return TurnCase("cancelled")
    if state in ("green", "needs_project_ci"):
        rebase = state == "green" and base is not None and not base.is_current
        return TurnCase(state, author_draft=author_draft, rebase=rebase)
    return TurnCase(state)


class FailedJob(NamedTuple):
    """A job of a failed fork run that did not pass, as listed in the state comment."""

    name: str
    url: str
    conclusion: str


# A full-matrix run can fail in dozens of jobs; the job statuses list them all.
MAX_LISTED_FAILED_JOBS = 10
FAILED_JOB_LIST_HEADING = "Jobs that did not pass:"
_FAILED_JOB_OUTCOMES = {
    "failure": "failed",
    "timed_out": "timed out",
    "cancelled": "cancelled",
    "startup_failure": "could not start",
}


def build_failed_job_list(failed_jobs: Sequence[FailedJob]) -> str:
    listed = [
        # Job names come from the contributor's workflow; a code span keeps them from posting
        # Markdown, including mentions, as the bot.
        f"- [`{_sanitize_path(job.name[:JOB_NAME_MAX_LENGTH])}`]({job.url}): "
        f"{_FAILED_JOB_OUTCOMES.get(job.conclusion, 'failed')}"
        for job in failed_jobs[:MAX_LISTED_FAILED_JOBS]
    ]
    if len(failed_jobs) > MAX_LISTED_FAILED_JOBS:
        listed.append(f"- and {len(failed_jobs) - MAX_LISTED_FAILED_JOBS} more, see the run")
    # One paragraph of the comment, so that ``strip_failed_job_list`` can find all of it.
    return FAILED_JOB_LIST_HEADING + "\n" + "\n".join(listed)


def strip_failed_job_list(body: str) -> str:
    """The state comment without its list of failed jobs."""
    return "\n\n".join(part for part in body.split("\n\n") if not part.startswith(FAILED_JOB_LIST_HEADING))


def tested_base_text(base: BaseCheck, *, base_ref: str) -> str:
    tested = f"`{base_ref}` at [`{base.sha[:10]}`](https://github.com/apache/airflow/commit/{base.sha})"
    behind = f"{base.behind} commits behind `{base_ref}` when the run turned green."
    if base.merged:
        return f"Fork CI tested this branch merged with {tested}, as project CI would, {behind}"
    text = (
        f"Fork CI tested this branch on top of {tested}, {behind} Fork CI tests the branch as it is, while "
        f"project CI would test it merged with the current `{base_ref}`."
    )
    if base.overlap is None:
        return f"{text} `{base_ref}` changed too many files since to tell whether it changed the same files."
    if base.overlap:
        listed = ", ".join(f"`{path}`" for path in base.overlap[:OVERLAP_LISTED])
        more = len(base.overlap) - OVERLAP_LISTED
        return f"{text} `{base_ref}` changed files this pull request changes since: {listed}" + (
            f" and {more} more." if more > 0 else "."
        )
    return f"{text} No commit since changed a file this pull request changes."


def _build_rebase_reason(base: BaseCheck) -> str:
    """Why a green run's base is not current; plain text, as it is also a status description."""
    if base.stale is not None:
        return base.stale
    if base.behind >= MAX_BEHIND_COMMITS:
        return f"the tested base is {base.behind} commits behind"
    if base.overlap is None:
        return "the base branch changed too many files since to check"
    return f"the base branch changed {len(base.overlap)} of the same files since"


_FORK_CI_PASSED_PREFIX = "Fork CI passed"
_REBASE_NEEDED_PREFIX_BEFORE_TURNS = "Rebase on "
_REBASE_NEEDED_PREFIX = f"{TURNS[TurnCase('green', rebase=True)].build_headline()} - "


def ci_passed_description(base: BaseCheck, *, base_ref: str) -> str:
    if base.merged:
        return (
            f"{_FORK_CI_PASSED_PREFIX}; merged with {base_ref}@{base.sha[:10]}, {base.behind} commits behind"
        )
    return (
        f"{_FORK_CI_PASSED_PREFIX}; base {base_ref}@{base.sha[:10]} was {base.behind} commits behind, "
        "no overlap"
    )


def rebase_needed_description(base: BaseCheck) -> str:
    return f"{_REBASE_NEEDED_PREFIX}{_build_rebase_reason(base)}"


def find_rebase_reason(description: str | None) -> str | None:
    """The reason in a `CI passed` description that asks a green fork run to rebase, None for others."""
    if description and description.startswith(_REBASE_NEEDED_PREFIX):
        return description[len(_REBASE_NEEDED_PREFIX) :]
    return None


def stale_ci_passed_description(reason: str) -> str:
    return f"{CI_PASSED_STALE_PREFIX}{reason}"


def is_stale_ci_passed_description(description: str | None) -> bool:
    """Whether a `CI passed` status description is the monitor's request to rebase a project CI result."""
    return bool(description) and description.startswith(CI_PASSED_STALE_PREFIX)  # type: ignore[union-attr]


def is_fork_ci_passed_description(description: str | None) -> bool:
    """
    Whether a `CI passed` status description is one the reconciler wrote from a fork run.

    The prefixes also match "Fork CI passed for this commit", written before the base was checked,
    and "Rebase on <base> and push: ...", written before the descriptions said whose turn it is.
    """
    if not description:
        return False
    return description.startswith(
        (_FORK_CI_PASSED_PREFIX, _REBASE_NEEDED_PREFIX_BEFORE_TURNS, _REBASE_NEEDED_PREFIX)
    ) or description in (
        CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
        CI_PASSED_REVOKED_DESCRIPTION,
        *CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTIONS,
        CI_PASSED_WAITING_FORK_CI_DESCRIPTION,
    )


def should_withhold_for_project_ci(state: str | None, description: str | None) -> bool:
    """
    Whether a `CI passed` status must become `pending` on a pull request moved to project CI.

    Any success but the one project CI earned is withheld, so a text not known here cannot let the pull
    request merge. The failure that asked a maintainer for `use project ci` is replaced too.
    """
    return (state == "success" and description != CI_PASSED_PROJECT_DESCRIPTION) or (
        state == "failure" and description in CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTIONS
    )


def is_project_ci_passed_description(description: str | None) -> bool:
    """
    Whether a `CI passed` status description is one the monitor writes for project CI.

    The scheduled runs' passes over the pull requests whose CI runs in apache/airflow write it, and
    write it back when a gated pull request with the same head commit overwrites it.
    """
    return description in (
        CI_PASSED_PROJECT_DESCRIPTION,
        CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
    ) or is_stale_ci_passed_description(description)


_RERUN_INTROS = {
    "failed": "To re-run only the failed jobs, for a flaky test:",
    "cancelled": "To re-run the cancelled jobs:",
}


def build_rerun_block(failed_run: str, fork: str) -> str:
    """The command that re-runs the jobs that did not pass in a fork run, from a marker's ``failed_run``."""
    run_id = failed_run.split(":", 1)[0]
    return _build_bash_block(f"gh run rerun {run_id} --failed -R {fork}")


def failure_notice_comment(
    case: TurnCase, *, sha: str, run_url: str | None, failed_run: str | None, fork: str | None
) -> str:
    """
    A new comment telling the author that fork CI failed.

    The state comment says so too, but it is edited, and GitHub notifies nobody of an edit.

    :param case: the turn of the failed run, ``failed`` or ``startup_failure``.
    """
    turn = TURNS[case]
    run = f"[The fork run]({run_url})" if run_url else "The fork run"
    if case.state == "startup_failure":
        what = (
            f"{run} of `{sha[:10]}` could not start in your fork, so no job ran. The fork CI comment "
            "earlier in this pull request says what to do next."
        )
    else:
        what = (
            f"{run} of `{sha[:10]}` failed in your fork. The fork CI comment earlier in this pull request "
            "lists the jobs that did not pass and what to do next."
        )
    parts = [f"**{turn.owner.value}: {turn.action}**", what]
    if failed_run and fork:
        parts.append(f"{_RERUN_INTROS['failed']}\n\n{build_rerun_block(failed_run, fork)}")
    return "\n\n".join(parts) + FOOTER


def state_comment(
    marker: Marker,
    *,
    fork: str | None = None,
    run_url: str | None,
    base_ref: str = "main",
    author_draft: bool = False,
    startup_failure: bool = False,
    cancelled: bool = False,
    failed_jobs: Sequence[FailedJob] = (),
) -> str:
    """
    The comment that tells a gated pull request whose turn it is; the marker keeps the state.

    :param author_draft: the pull request is a draft its author made.
    :param startup_failure: the fork run of a failed state did not start.
    :param cancelled: the fork run of a failed state was cancelled.
    :param failed_jobs: the jobs of a failed state's fork run that did not pass.
    """
    base = marker.base if marker.state == "green" else None
    case = find_turn_case(
        marker.state,
        author_draft=author_draft,
        startup_failure=startup_failure,
        cancelled=cancelled,
        base=base,
    )
    turn = TURNS[case]
    if fork is None and any("{fork}" in text for text in (turn.author, turn.maintainers, turn.more)):
        raise ValueError(f"The texts of {case.state!r} give commands for the fork, so they need it")
    fields = {
        "fork": fork,
        "sha": marker.sha[:10],
        "base_ref": base_ref,
        "rebase_reason": _build_rebase_reason(base) if base is not None and case.rebase else "",
        "project_ci_reason": _PROJECT_CI_REASONS[marker.changes_ci is not False]
        if case.state == "needs_project_ci"
        else "",
    }
    parts = [
        render_marker(marker),
        f"**{turn.build_headline()}**",
        f"**Author:** {turn.author.format(**fields)}",
    ]
    if case.state in ("failed", "cancelled"):
        if failed_jobs:
            parts.append(build_failed_job_list(failed_jobs))
        if marker.failed_run and fork:
            parts.append(f"{_RERUN_INTROS[case.state]}\n\n{build_rerun_block(marker.failed_run, fork)}")
    parts.append(f"**Maintainers:** {turn.maintainers.format(**fields)}")
    more = [turn.more.format(**fields)] if turn.more else []
    if case.state == "needs_project_ci" and marker.ci_files:
        more.append(
            "The CI files this pull request changes:\n\n"
            + build_ci_file_list(marker.ci_files, more=marker.ci_files_more)
        )
    if base is not None:
        more.append(tested_base_text(base, base_ref=base_ref))
    if run_url:
        more.append(f"Latest run: {run_url}")
    if turn.runs_in_fork:
        more.append(WHY_FORK_CI)
    more.append(f"How this works: [CI in your fork]({CONTRIBUTING_URL}).")
    parts.append("<details><summary>More</summary>\n\n" + "\n\n".join(more) + "\n\n</details>")
    return "\n\n".join(parts) + FOOTER


def gate_modified_close_comment(*, change: str | None) -> str:
    return (
        f"**{Owner.AUTHOR.value}: {_REMOVE_GATE_CHANGE_ACTION}, then reopen**\n\n"
        f"Closing this pull request because it changes the fork CI gate{f': {change}' if change else ''}.\n\n"
        "The gate decides whether a pull request runs its CI in apache/airflow or in the contributor's "
        "fork. It is made of the `gate` job of `.github/workflows/ci-amd.yml`, "
        "`dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py`, `.github/fork-ci-gate.toml` and the fork CI "
        "monitor, and a pull request whose CI runs in a fork must not change it, because the change would "
        "decide where its own CI runs. The one exception is adding, changing or removing your own `[pilot]` "
        "entry in `.github/fork-ci-gate.toml`.\n\n"
        "If the change was accidental, push a commit that removes the change to the gate files, then "
        "reopen the pull request. If the change is wanted, a maintainer adds the `use project ci` label, "
        "then reopens it; reopened without the label, it is closed again." + FOOTER
    )


def nudge_comment(*, fork: str) -> str:
    return (
        f"**{Owner.AUTHOR.value}: {_PUSH_ACTION}**\n\n"
        f"The `Tests (AMD)` workflow is now enabled in {fork}. It only runs for pushes made after it was "
        "enabled, so push a new commit to start CI for this pull request:\n\n"
        + _build_bash_block(*_PUSH_NEW_COMMIT)
        + FOOTER
    )


_DISABLED_REASONS = {
    "disabled_manually": "was disabled in your fork, from its Actions tab or with `gh workflow disable`",
    "disabled_inactivity": "was disabled by GitHub because your fork had no activity for 60 days",
    "disabled_fork": "is disabled in your fork",
    "missing": "is missing from your fork, for example because its `main` was reset to an older commit",
}


def workflow_disabled_comment(*, fork: str, workflow_state: str | None) -> str:
    reason = _DISABLED_REASONS.get(workflow_state or "missing", "is not enabled in your fork")
    return (
        f"**{Owner.AUTHOR.value}: {_ENABLE_ACTION} again**\n\n"
        f"The `Tests (AMD)` workflow {reason}, so pushes to this branch no longer run CI, and this pull "
        "request stays a draft until they do. "
        + _SYNC_ENABLE_AND_PUSH.format(fork=fork)
        + f"\n\n{_ENABLE_IN_BROWSER.format(fork=fork)}\n\n{_AUDIT} See [CI in your fork]({CONTRIBUTING_URL})."
        + FOOTER
    )


def inactivity_close_comment(*, days: int, fork: str) -> str:
    return (
        f"**{Owner.AUTHOR.value}: {_ENABLE_THEN_REOPEN_ACTION}**\n\n"
        f"Closing this pull request because CI has not run in your fork for {days} days. {WHY_FORK_CI}\n\n"
        f"{_SYNC_MAIN} and make sure the `Tests (AMD)` workflow is enabled in your fork:\n\n"
        + _build_bash_block(*_ENABLE_WORKFLOW).format(fork=fork)
        + f"\n\n{_ENABLE_IN_BROWSER.format(fork=fork)}\n\n"
        f"Then reopen this pull request, which restarts the {days}-day period, and push a new commit:\n\n"
        + _build_bash_block(*_PUSH_NEW_COMMIT)
        + f"\n\n{_AUDIT} See [CI in your fork]({CONTRIBUTING_URL})."
        + FOOTER
    )


def tamper_close_comment(*, run_url: str) -> str:
    return (
        f"**{Owner.MAINTAINERS.value}: {_CHECK_BYPASS_RUN_ACTION}**\n\n"
        "Closing this pull request because project CI ran for it in apache/airflow although it is "
        f"set to run its CI in the contributor's fork: {run_url}\n\n"
        "The pull request changes files under `.github/workflows/`. Such changes cannot be verified "
        "in apache/airflow without a maintainer, because they can change which CI runs. If the "
        "workflow change is wanted, a maintainer adds the `use project ci` label, then reopens the pull "
        "request." + FOOTER
    )


# A long list of contributor-chosen paths would bury the explanation.
MAX_LISTED_CI_FILES = 10


def _sanitize_path(path: str) -> str:
    # File names are the contributor's; a backtick or a line break would end the code span and let
    # them post Markdown, including mentions, as the bot.
    return "".join(char if char.isprintable() and char != "`" else "?" for char in path)


# A path can run to thousands of characters, and the state comment holds each listed path twice (in
# its list and its marker) within GitHub's 65,536-character limit on a comment.
CI_FILE_PATH_MAX_LENGTH = 200


def shorten_ci_path(path: str) -> str:
    """The path, cut to ``CI_FILE_PATH_MAX_LENGTH`` from its start, so that its file name stays."""
    if len(path) <= CI_FILE_PATH_MAX_LENGTH:
        return path
    return "..." + path[-(CI_FILE_PATH_MAX_LENGTH - 3) :]


def build_ci_file_list(ci_files: Sequence[str], *, more: int = 0) -> str:
    """:param more: files left out of ``ci_files`` before, counted with those left out here."""
    listed = [f"- `{_sanitize_path(shorten_ci_path(path))}`" for path in ci_files[:MAX_LISTED_CI_FILES]]
    more += max(len(ci_files) - MAX_LISTED_CI_FILES, 0)
    if more:
        listed.append(f"- and {more} more")
    return "\n".join(listed)


CI_MODIFICATION_MARKER = "<!-- workflow-approval: ci-modification -->"


GATED_NOTE_SENTENCE = (
    " CI for this pull request runs in the author's fork, so any green result and `CI passed` status will "
    "come from a run that executed these changed files."
)


def ci_modification_note_comment(*, ci_files: list[str], gated: bool) -> str:
    return (
        f"{CI_MODIFICATION_MARKER}\n\n"
        f"**{Owner.NOBODY.value}: maintainers review the CI change with the rest of the pull request**\n\n"
        "This pull request changes files that CI uses:\n\n"
        + build_ci_file_list(ci_files)
        + "\n\nThey do not decide which CI jobs run or on which runners, so its workflow runs are not "
        "held for this." + (GATED_NOTE_SENTENCE if gated else "") + FOOTER
    )


_STATUS_DESCRIPTIONS_BEFORE_TURNS = {
    "running": "Fork CI running - see Details",
    "failed": "Fork CI failed - see Details",
    "green": "Fork CI passed - see Details",
    "gate_bypassed": "Project CI ran for a gated pull request - see Details",
}

# (commit status state, description) of a finished fork job, by its conclusion. Queued and running
# jobs are not reported: each status is one write, commit statuses can only be posted one at a time
# (GraphQL has no mutation for them), and `Fork CI / Tests (AMD)` already shows the run as running.
JOB_STATUSES = {
    "success": ("success", "Passed in the fork - see Details"),
    "failure": ("failure", "Failed in the fork - see Details"),
    "timed_out": ("failure", "Timed out in the fork - see Details"),
    "startup_failure": ("failure", "Failed to start in the fork - see Details"),
    "cancelled": ("failure", "Cancelled in the fork - see Details"),
}


# Commit statuses cannot be deleted and have no neutral state. A job reported for an earlier run that
# the latest completed run does not have is overwritten with this, so it no longer shows as running
# or failed; `Fork CI / Tests (AMD)` is what tells the result.
STALE_JOB_STATUS = ("success", "Not in the latest fork run - see Fork CI / Tests (AMD)")


def cancelled_jobs_status(cancelled: int) -> tuple[str, str]:
    """The ``(state, description)`` of the CANCELLED_JOBS_CONTEXT status for a fork run."""
    if cancelled:
        return (
            "failure",
            f"{cancelled} job{'' if cancelled == 1 else 's'} cancelled in the fork - see Details",
        )
    return "success", "No jobs cancelled in the latest fork run"


def job_status_context(job_name: str) -> str:
    # A line break or control character would make an unreadable check name.
    name = "".join(char if char.isprintable() else " " for char in job_name).strip()
    if len(name) > JOB_NAME_MAX_LENGTH:
        name = f"{name[: JOB_NAME_MAX_LENGTH - 1]}…"
    return f"{JOB_STATUS_CONTEXT_PREFIX}{name}"


STATUS_STATES = {
    "setup_required": "error",
    "awaiting_push": "pending",
    "running": "pending",
    "failed": "failure",
    # Not a state of its own: a failed state whose fork run did not start is handled as failed.
    "startup_failure": "failure",
    # Not a state of its own either: a failed state whose fork run was cancelled.
    "cancelled": "failure",
    "green": "success",
    "needs_project_ci": "pending",
    "gate_bypassed": "error",
    "released": "success",
    "ungated": "success",
    "gate_modified": "error",
}


class JobCounts(NamedTuple):
    """The passed and cancelled jobs of a fork run, which are not posted as job statuses of their own."""

    passed: int
    cancelled: int = 0


# States whose `Fork CI / Tests (AMD)` description counts the fork run's passed and cancelled jobs.
STATES_WITH_JOB_COUNTS = frozenset({"running", "failed", "cancelled", "green"})
_JOB_COUNTS_SUFFIX = re.compile(r" \((\d+) jobs? passed(?:, (\d+) cancelled)?\)\Z")


def status_description(case: TurnCase, job_counts: JobCounts | None = None) -> str:
    description = TURNS[case].build_headline()
    if job_counts is None or case.state not in STATES_WITH_JOB_COUNTS:
        return description
    counts = f"{job_counts.passed} job{'' if job_counts.passed == 1 else 's'} passed"
    if job_counts.cancelled:
        counts += f", {job_counts.cancelled} cancelled"
    return f"{description} ({counts})"


_STATES_BY_STATUS = {
    **{
        (STATUS_STATES[state], description): state
        for state, description in _STATUS_DESCRIPTIONS_BEFORE_TURNS.items()
    },
    **{
        (STATUS_STATES[case.state], status_description(case)): case.state
        for case in TURNS
        if case.state in STATUS_STATES
    },
}


def find_status_state(github_state: str, description: str) -> str | None:
    """The state of a status the reconciler posted, from its state and its description without job counts."""
    return _STATES_BY_STATUS.get((github_state, description))


def split_job_counts(description: str) -> tuple[str, JobCounts | None]:
    """A status description without its job counts, and the counts; None without them."""
    match = _JOB_COUNTS_SUFFIX.search(description)
    if match is None:
        return description, None
    return description[: match.start()], JobCounts(int(match[1]), int(match[2] or 0))


def unauthorized_project_ci_label_comment() -> str:
    return (
        f"**{Owner.MAINTAINERS.value}: authorize project CI**\n\n"
        "The `use project ci` label was removed because its latest actor does not "
        "have write permission or higher and is not a collaborator labelling their own "
        "pull request. A project committer must apply the label to authorize project CI." + FOOTER
    )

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
Reconciler for pull requests gated to fork CI (AIP-120), run on a schedule and for each push to them.

``classify`` is a pure function from what GitHub recorded about one pull request to the mutations
that bring it to the desired state; ``run_reconcile`` gathers that data and applies the result.
See "Reconciler" in dev/breeze/doc/ci/08_fork_ci_for_external_contributors.md.

Part of the fork CI gate: a pull request whose CI runs in the contributor's fork and changes
this file is closed by the fork CI monitor, see "Gate protection" in the same document.
"""

from __future__ import annotations

import base64
import functools
import json
import re
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import quote

import yaml

from airflow_breeze.utils.console import console_print
from airflow_breeze.utils.fork_ci_gate import (
    GATED_REASONS,
    LABEL_FORK_CI_REQUIRED,
    LABEL_NEEDS_PROJECT_CI,
    LABEL_READY_FOR_REVIEW,
    LABEL_USE_FORK_CI,
    LABEL_USE_PROJECT_CI,
    TAMPER_CHECKED_REASONS,
    TRUSTED_ASSOCIATIONS,
    GateConfig,
    GateEvent,
    decide,
    parse_config,
    parse_github_datetime,
)
from airflow_breeze.utils.fork_ci_github import SERVER_ERROR, GitHubClient, GitHubError
from airflow_breeze.utils.fork_ci_messages import (
    CANCELLED_JOBS_CONTEXT,
    CI_PASSED_CHANGES_CI_DESCRIPTION,
    CI_PASSED_CONTEXT,
    CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTION,
    CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTIONS,
    CI_PASSED_PROJECT_DESCRIPTION,
    CI_PASSED_REVOKED_DESCRIPTION,
    CI_PASSED_STALE_DOCS_URL,
    CI_PASSED_WAITING_FORK_CI_DESCRIPTION,
    CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
    CI_RUN_STARTED_CONTEXT,
    CI_RUN_STARTED_DESCRIPTION,
    CI_RUN_STARTED_PROJECT_DESCRIPTION,
    JOB_STATUS_CONTEXT_PREFIX,
    JOB_STATUSES,
    MAX_BEHIND_COMMITS,
    MAX_LISTED_CI_FILES,
    STALE_JOB_STATUS,
    STATES_WITH_JOB_COUNTS,
    STATUS_CONTEXT,
    STATUS_STATES,
    TURNS,
    BaseCheck,
    FailedJob,
    JobCounts,
    Marker,
    Owner,
    TurnCase,
    cancelled_jobs_status,
    ci_passed_description,
    failure_notice_comment,
    find_rebase_reason,
    find_status_state,
    find_turn_case,
    fork_actions_url,
    gate_modified_close_comment,
    inactivity_close_comment,
    is_fork_ci_passed_description,
    is_project_ci_passed_description,
    is_stale_ci_passed_description,
    job_status_context,
    nudge_comment,
    parse_marker,
    rebase_needed_description,
    shorten_ci_path,
    should_withhold_for_project_ci,
    split_job_counts,
    stale_ci_passed_description,
    state_comment,
    status_description,
    strip_failed_job_list,
    tamper_close_comment,
    unauthorized_project_ci_label_comment,
    workflow_disabled_comment,
)

CI_WORKFLOW_FILE = "ci-amd.yml"
# The workflows that run a pull request's CI in apache/airflow, depending on its base branch:
# ci-amd.yml on main and on release branches it was backported to, ci-amd-arm.yml on release
# branches cut before ci-amd.yml existed, ci.yml on the older v2 and providers release branches,
# airflow-ctl-tests.yml on the airflow-ctl release branches. A run of any of them reports
# `CI run started`, which both CI rulesets require on every base.
PROJECT_CI_WORKFLOW_FILES = frozenset({CI_WORKFLOW_FILE, "ci-amd-arm.yml", "ci.yml", "airflow-ctl-tests.yml"})
# The files the gate job of ci-amd.yml reads from a pull request's base branch.
GATE_CONFIG_PATH = ".github/fork-ci-gate.toml"
GATE_SCRIPT_PATH = "dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py"
CI_WORKFLOW_PATH = f".github/workflows/{CI_WORKFLOW_FILE}"
# Files of the fork CI gate that a pull request whose CI runs in a fork must not change at all.
# The gate configuration and the gate job in ci-amd.yml are checked separately, since the first
# may carry the author's own pilot entry and the second shares its file with the CI pipeline.
GATE_PROTECTED_PATHS = frozenset(
    {
        GATE_SCRIPT_PATH,
        "dev/breeze/src/airflow_breeze/utils/fork_ci_github.py",
        "dev/breeze/src/airflow_breeze/utils/fork_ci_messages.py",
        "dev/breeze/src/airflow_breeze/utils/fork_ci_reconcile.py",
        ".github/workflows/fork-ci-monitor.yml",
    }
)
GATE_JOB_NAME = "Fork CI gate"
# Jobs that also run, without needing the gate, in a run the gate left to fork CI: main's
# check-run-needed (no steps outside schedule and push runs) and the "CI passed" gate job of the
# merge ruleset, which reports as "CI passed (project CI not run)" when project CI was skipped and
# as "CI passed (run cancelled)" when a newer push cancelled the run before build-info started --
# "CI passed" in a workflow from before that name. Like the gate, each must finish within
# GATE_MAX_DURATION, so project CI work moved under one of these names counts. Each runs once, so
# the names of one job are grouped: repeating short jobs under them counts too.
GATED_RUN_JOBS = (
    frozenset({"Check if the run is needed"}),
    frozenset({"CI passed (project CI not run)", "CI passed (run cancelled)", "CI passed"}),
)
GATED_RUN_JOB_NAMES = frozenset[str]().union(*GATED_RUN_JOBS)
CHECK_RUN_NEEDED_JOB_NAME = "Check if the run is needed"
BUILD_INFO_JOB_NAME = "Build info"
# The step of build-info that names the base branch commit and merge base every job of a fork run
# merges the head commit with (ci-amd.yml).
TESTED_MERGE_STEP = re.compile(
    r"^Test merged with apache/airflow (?P<base_ref>\S+)@(?P<base_sha>[0-9a-f]{40}), "
    r"merge base (?P<merge_base>[0-9a-f]{40})$"
)
PROJECT_CI_NOT_RUN_JOB_NAME = "CI passed (project CI not run)"
CI_PASSED_CANCELLED_JOB_NAME = "CI passed (run cancelled)"
BOT_LOGINS = frozenset(
    {
        "github-actions",
        "github-actions[bot]",
        "airflow-triage-bot",
        "codecov",
        "codecov[bot]",
        "dependabot",
        "dependabot[bot]",
        "asf-ci[bot]",
        "asfbot",
    }
)
DISCOVERY_WINDOW = timedelta(hours=24)
PASS_TWO_PAGE_SIZE = 25
# Reviews read for whose turn it is. Every reply in a review thread is a review, so an author's
# replies can outnumber the maintainer's review before them; without nested comments these are cheap.
TURN_REVIEWS_READ = 30
FORK_BATCH_SIZE = 50
FORK_RUN_WAIT = timedelta(seconds=30)
FORK_RUN_READ_INTERVAL = timedelta(seconds=15)
# The cron interval of fork-ci-monitor.yml. A fork run's end, and its start when a targeted run does
# not see it, reach a pull request only when a scheduled run sees them, so this is how late they can
# be; the write budgets and alert thresholds below are per scheduled run and derived from it, to keep
# their hourly totals when it changes.
MONITOR_INTERVAL = timedelta(minutes=5)
RUNS_PER_HOUR = timedelta(hours=1) // MONITOR_INTERVAL


def count_runs_in(duration: timedelta) -> int:
    return max(duration // MONITOR_INTERVAL, 1)


# Project CI runs created this long ago or later are checked for gate tampering. Several hours
# overlap the monitor's cadence, so a tampered run is seen even after the pull request was
# pushed again with the gate restored.
TAMPER_WINDOW = timedelta(hours=6)
# A ci-amd.yml run in which only the gate executed finishes in about a minute; only longer runs
# can have done project CI work and are worth listing jobs for.
SUSPICIOUS_RUN_DURATION = timedelta(minutes=5)
GATE_MAX_DURATION = timedelta(minutes=5)
# Paths that decide the build-info outputs (which jobs run and on which runners): the workflows
# and actions, the gate's configuration, the breeze sources whose selective checks compute those
# outputs, the files that install breeze, and scripts/ci/prek/, which holds the script selective
# checks runs to generate the gitignored generated/provider_dependencies.json. That script runs
# with its directory first on sys.path, so any module added there, such as a `yaml.py`, would run
# too. A pull request changing them controls its own fork CI result and could change where project
# CI runs. Other CI scripts, Dockerfiles and prek configuration only change what a selected job does,
# which review of the diff covers like any other change.
CI_DEFINING_PREFIXES = (
    ".github/",
    "dev/breeze/src/",
    "scripts/ci/prek/",
)
CI_DEFINING_FILES = frozenset(
    {
        "dev/breeze/pyproject.toml",
        "dev/breeze/uv.lock",
        "scripts/ci/install_breeze.sh",
    }
)
# The parts of .github/ that decide no job or runner. They are listed rather than the parts that do, so
# that a new kind of file there, such as a script a workflow reads, holds the pull request by default.
NOT_CI_DEFINING_PREFIXES = (
    ".github/ISSUE_TEMPLATE/",
    ".github/instructions/",
    ".github/skills/",
)
NOT_CI_DEFINING_FILES = frozenset(
    {
        ".github/AGENTS.md",
        ".github/CODEOWNERS",
        ".github/PULL_REQUEST_TEMPLATE.md",
        ".github/SECURITY.md",
        ".github/boring-cyborg.yml",
        ".github/dependabot.yml",
        ".github/mergeable.yml",
        ".github/zizmor.yml",
    }
)
PULL_REQUEST_FILES_CAP = 3000
COMPARE_FILES_CAP = 300
SLACK_SECTION_LIMIT = 3000
SLACK_MAX_BLOCKS = 50
SLACK_ITEM_LIMIT = 500
# The error text a Slack item quotes; the full error is in the run log.
ERROR_TEXT_LIMIT = 200
# How GitHubClient ends a failed `gh` call's message, after the call's arguments.
GH_FAILURE = re.compile(
    r" (?:failed: |(?=still failing after \d+ attempts: )|(?=still rate limited after \d+ attempts)"
    r"|(?=timed out after \d+s))"
)
# Events whose runs use the workflow files of the pull request's merge commit, so a pull request
# can change what they run. pull_request_target and issue_comment use the base branch's files.
MERGE_REF_EVENTS = ("pull_request", "pull_request_review", "pull_request_review_comment")

# Jobs of every fork run whose outcome the `Fork CI / Tests (AMD)` status already shows.
UNREPORTED_JOB_NAMES = GATED_RUN_JOB_NAMES | {GATE_JOB_NAME, "Platform: AMD"}
RUNNING_JOB_STATUSES = frozenset({"queued", "waiting", "pending", "requested", "in_progress"})
JOB_STATE_RANKS = {"failure": 0, "pending": 1, "success": 2}
# Commit statuses count towards GitHub's limit of 500 content-creating requests per hour, shared by
# every workflow of the repository. This keeps job statuses under half of it; the rest follow on a
# later run, failures first. See "Write budget" in the design doc.
JOB_STATUSES_PER_HOUR = 240
# GitHub starts scheduled runs later than their cron, the monitor often only every 9-10 minutes, so a
# run gets the hourly budgets of job statuses and plan writes for the time since the previous
# scheduled run started rather than for MONITOR_INTERVAL. At
# most this long is counted, so a run after a gap (a disabled workflow, a lost record) stays at half
# of GitHub's limit of 80 content-creating requests a minute.
MAX_JOB_STATUS_BUDGET_INTERVAL = timedelta(minutes=10)
MONITOR_WORKFLOW_FILE = "fork-ci-monitor.yml"
# A gated run of a contributor whose runs need approval has two attempts: the one held for approval,
# and the approved one. Runs re-run beyond that are kept, which bounds the attempts read per run.
MAX_GATED_RUN_ATTEMPTS = 2
# Enough to find the previous started scheduled run behind those waiting in the concurrency group.
MONITOR_RUNS_READ = 10
NOT_STARTED_RUN_STATUSES = frozenset({"queued", "waiting", "pending", "requested"})


def compute_budget_interval(since_previous_run: timedelta | None) -> timedelta:
    """The time a run's hourly budgets are counted for; without a previous run, one ``MONITOR_INTERVAL``."""
    if since_previous_run is None:
        since_previous_run = MONITOR_INTERVAL
    return min(max(since_previous_run, timedelta(0)), MAX_JOB_STATUS_BUDGET_INTERVAL)


def compute_job_status_budget(since_previous_run: timedelta | None) -> int:
    """The job status writes a run may make."""
    return JOB_STATUSES_PER_HOUR * compute_budget_interval(since_previous_run) // timedelta(hours=1)


def compute_plan_write_budget(since_previous_run: timedelta | None) -> int:
    """The plan writes a scheduled run may make, see ``limit_plan``."""
    return PLAN_WRITES_PER_HOUR * compute_budget_interval(since_previous_run) // timedelta(hours=1)


# The writes of the plans of one run, other than those that block a merge. A change that reaches many
# pull requests at once, such as a merged `must rebase` pull request flipping every green one to a
# rebase request, would otherwise write about four times per pull request in one run: past GitHub's
# limits for the whole repository with a few hundred of them. Past this, a plan writes only its
# merge-blocking `CI passed` status; it is computed again from what the pull request shows, so the
# next run writes the rest. Pull requests that change only a little each run stay well below it.
# Those `CI passed` writes have no limit, so a pull request is never mergeable on a result that no
# longer holds; the GitHub client paces them per minute, and hundreds of them still pass 500 an hour.
PLAN_WRITES_PER_HOUR = 240
MAX_PLAN_WRITES_PER_RUN = PLAN_WRITES_PER_HOUR // RUNS_PER_HOUR

# `CI run started` statuses of pull requests whose CI runs in apache/airflow come out of that budget
# first: one write per new head commit, which merging waits for, while job statuses are informational.
# At most this many, so job statuses keep the rest; the first runs after the check became required
# catch up on the open pull requests a batch at a time, most recently updated first.
MAX_CI_RUN_STARTED_PER_RUN = 80 // RUNS_PER_HOUR
# `CI passed` successes for pull requests carrying `use project ci`, written once per new project CI
# pass, so far fewer than this per run. Revoking a success is never limited.
MAX_PROJECT_CI_PASSED_PER_RUN = max(20 // RUNS_PER_HOUR, 1)
# The GitHub Actions app, whose check suites are the workflow runs of a commit.
GITHUB_ACTIONS_APP_ID = 15368
# GitHub answering with rate limits in this many consecutive runs is reported: a single burst is
# retried, while a persisting one means the repository's shared limits are close to exhausted.
RATE_LIMITED_RUNS_BEFORE_ALERT = count_runs_in(timedelta(minutes=30))
# Reading a fork run's jobs fails now and then on GitHub server errors (HTTP 502, a reset HTTP/2
# stream) that the next run gets past, so a pull request whose job statuses failed is only reported
# when it failed in this many consecutive runs.
JOB_STATUS_FAILURE_RUNS_BEFORE_ALERT = count_runs_in(timedelta(minutes=45))
# Fixed text, so the item is posted to Slack once while the failure persists, whatever the error;
# the run log has each run's error.
JOB_STATUSES_FAILED_REASON = (
    f"reporting job statuses failed in {JOB_STATUS_FAILURE_RUNS_BEFORE_ALERT} runs in a row; "
    "the run log has the errors"
)
# A pull request whose fork run finished this long ago with job statuses still not all posted is
# reported. Deferring alone is not: several full-matrix fork runs at once (about 130 statuses each)
# keep later runs deferring for hours while every one of them makes progress.
MIRROR_DELAY_BEFORE_ALERT = timedelta(hours=1)
RATE_LIMITED_NOTE = (
    f"GitHub rate-limited the fork CI monitor in {RATE_LIMITED_RUNS_BEFORE_ALERT} runs in a row; the "
    "repository's shared GITHUB_TOKEN limits are close to exhausted. Consider `job_statuses = false` in "
    ".github/fork-ci-gate.toml (see dev/AGENTS.md)"
)

RUNNING_STATUSES = frozenset({"QUEUED", "IN_PROGRESS", "PENDING", "WAITING", "REQUESTED"})
FAILED_CONCLUSIONS = frozenset({"FAILURE", "CANCELLED", "TIMED_OUT", "STARTUP_FAILURE", "ACTION_REQUIRED"})
SETUP_WORKFLOW_STATES = frozenset({"disabled_fork", "disabled_inactivity", "disabled_manually", "missing"})


class ForkState(str, Enum):
    SETUP_REQUIRED = "setup_required"
    AWAITING_PUSH = "awaiting_push"
    RUNNING = "running"
    FAILED = "failed"
    GREEN = "green"
    NEEDS_PROJECT_CI = "needs_project_ci"
    GATE_BYPASSED = "gate_bypassed"
    CLOSED = "closed"
    RELEASED = "released"
    UNGATED = "ungated"
    GATE_MODIFIED = "gate_modified"


CLOSABLE_STATES = frozenset({ForkState.SETUP_REQUIRED, ForkState.AWAITING_PUSH})
# States whose plan closes a pull request or reports gate tampering: never left for a later run.
URGENT_STATES = frozenset({ForkState.GATE_BYPASSED, ForkState.GATE_MODIFIED, ForkState.CLOSED})


@dataclass(frozen=True)
class WorkflowRun:
    """A run of a workflow in apache/airflow triggered by a pull_request event."""

    id: int
    path: str
    html_url: str
    head_sha: str
    head_repo: str
    head_branch: str
    created_at: datetime
    run_started_at: datetime
    updated_at: datetime
    status: str
    conclusion: str | None = None
    event: str = "pull_request"
    run_attempt: int = 1

    @property
    def workflow_file(self) -> str:
        return self.path.rsplit("/", 1)[-1]

    def is_long_running(self, now: datetime) -> bool:
        # Time spent waiting for a runner is not work, so a run that has not started is never
        # long. A running one is judged as it goes: one tampered to outlast the tamper window
        # would otherwise never be judged at all.
        if self.status == "completed":
            return self.updated_at - self.run_started_at >= SUSPICIOUS_RUN_DURATION
        return self.status == "in_progress" and now - self.run_started_at >= SUSPICIOUS_RUN_DURATION


@dataclass(frozen=True)
class PullRequestSnapshot:
    number: int
    node_id: str
    is_draft: bool
    labels: tuple[str, ...]
    author_login: str
    author_association: str
    created_at: datetime
    head_sha: str
    head_repo: str | None
    base_ref: str
    head_ref: str = ""
    last_draft_actor: str | None = None
    last_project_ci_unlabel_at: datetime | None = None
    last_reopened_at: datetime | None = None
    last_reopened_by_anyone_at: datetime | None = None
    last_base_change_at: datetime | None = None
    last_comment_at: datetime | None = None
    # The latest submitted review by someone else than the author with an author association in
    # TRUSTED_ASSOCIATIONS. A committer whose apache membership is private is reported as CONTRIBUTOR,
    # so their review does not count.
    last_maintainer_review_at: datetime | None = None
    # The `state` of that review, such as APPROVED or CHANGES_REQUESTED.
    last_maintainer_review_state: str | None = None
    # The author's latest comment or submitted review; a reply in a review thread is a review.
    last_author_activity_at: datetime | None = None
    last_ready_for_review_at: datetime | None = None
    # (changed at, previous base, new base) for each retarget, oldest first.
    base_changes: tuple[tuple[datetime, str, str], ...] = ()
    current_status: tuple[str, str, str] | None = None
    status_created_at: datetime | None = None
    ci_passed_state: str | None = None
    ci_passed_description: str | None = None
    ci_run_started_state: str | None = None
    # GateEvent.ci_run_at of a pilot's pull request created before they joined; set from its
    # `fork ci required` label by `mark_older_pilot_pull_request`.
    ci_run_at: datetime | None = None
    # The join instant of such a pull request when project CI was allowed for it before then, so its
    # runs from before it are not gate tampering.
    pilot_joined_at: datetime | None = None
    marker: Marker | None = None
    marker_comment_id: int | None = None
    marker_comment_body: str | None = None
    marker_error: str | None = None
    # Set when the state comment was not among the comments fetched with the pull request and
    # more comments follow; the reconciler pages from here before deciding anything.
    comments_cursor: str | None = None
    # Set when the pull request's last listed commit is not its head: GitHub orders the commit list
    # by date, so after a rebase that keeps old dates the statuses read with it belong to another
    # commit. The reconciler reads the head's statuses before deciding anything.
    head_status_unread: bool = False


@dataclass(frozen=True)
class ForkObservation:
    suite_status: str | None = None
    suite_conclusion: str | None = None
    run_url: str | None = None
    run_id: int | None = None
    run_attempt: int | None = None
    # When the fork's check suite last changed, for a completed one when the run finished.
    completed_at: datetime | None = None
    workflow_state: str | None = None
    error: str | None = None


@dataclass
class Plan:
    state: ForkState | None = None
    add_labels: list[str] = field(default_factory=list)
    remove_labels: list[str] = field(default_factory=list)
    draft: bool | None = None
    status: tuple[str, str, str] | None = None
    # (state, target URL, description) of the `CI passed` status.
    ci_passed: tuple[str, str, str] | None = None
    # (state, target URL, description) of the `CI run started` status.
    ci_run_started: tuple[str, str, str] | None = None
    marker_comment: str | None = None
    new_comments: list[str] = field(default_factory=list)
    close: bool = False
    attention: list[str] = field(default_factory=list)
    unknown: list[str] = field(default_factory=list)
    rerun_refused: bool = False


def _set_label(plan: Plan, labels: set[str], label: str, *, present: bool) -> None:
    if present and label not in labels:
        plan.add_labels.append(label)
    elif not present and label in labels:
        plan.remove_labels.append(label)


@dataclass(frozen=True)
class Projection:
    """
    What a gated pull request shows in a state; None leaves its draft state or label as it is.

    :param draft: whether the pull request should be a draft.
    :param ready_for_review: whether it carries `ready for maintainer review`.
    :param needs_project_ci: whether it carries `needs project ci`.
    """

    draft: bool | None
    ready_for_review: bool | None
    needs_project_ci: bool


def compute_projection(state: ForkState, *, author_draft: bool) -> Projection:
    """
    Return what a pull request shows in a state.

    :param author_draft: the pull request is a draft that the bot did not make, including one opened
        as a draft. It is never undrafted and waits for its author, not for a maintainer.
    """
    if state in (ForkState.GREEN, ForkState.NEEDS_PROJECT_CI):
        if author_draft:
            return Projection(draft=None, ready_for_review=False, needs_project_ci=False)
        return Projection(
            draft=False,
            ready_for_review=state == ForkState.GREEN,
            needs_project_ci=state == ForkState.NEEDS_PROJECT_CI,
        )
    if state in (ForkState.RELEASED, ForkState.UNGATED):
        return Projection(
            draft=None if author_draft else False, ready_for_review=None, needs_project_ci=False
        )
    if state in (ForkState.SETUP_REQUIRED, ForkState.AWAITING_PUSH):
        return Projection(draft=True, ready_for_review=False, needs_project_ci=False)
    # A running or failed pull request keeps its draft state, so a flaky test after a rebase does
    # not draft an approved one. A closed one is not drafted, since the draft-state job runs after
    # the close and GitHub refuses to draft a closed pull request.
    if state in (
        ForkState.RUNNING,
        ForkState.FAILED,
        ForkState.CLOSED,
        ForkState.GATE_BYPASSED,
        ForkState.GATE_MODIFIED,
    ):
        return Projection(draft=None, ready_for_review=False, needs_project_ci=False)
    raise ValueError(f"No projection for fork CI state {state.value!r}")


def _is_author_draft(pr: PullRequestSnapshot) -> bool:
    return pr.is_draft and not _is_bot(pr.last_draft_actor)


def _enter_state(plan: Plan, pr: PullRequestSnapshot, labels: set[str], state: ForkState) -> None:
    plan.state = state
    projection = compute_projection(state, author_draft=_is_author_draft(pr))
    if projection.draft is not None and projection.draft != pr.is_draft:
        plan.draft = projection.draft
    if projection.ready_for_review is not None:
        _set_label(plan, labels, LABEL_READY_FOR_REVIEW, present=projection.ready_for_review)
    _set_label(plan, labels, LABEL_NEEDS_PROJECT_CI, present=projection.needs_project_ci)


def _workflow_file(resource_path: str | None) -> str:
    return (resource_path or "").rsplit("/", 1)[-1]


def _is_bot(login: str | None) -> bool:
    if not login:
        return False
    normalized = login.casefold()
    return normalized in BOT_LOGINS or normalized.endswith("[bot]")


def observe_fork_state(fork: ForkObservation, marker: Marker | None) -> tuple[ForkState | None, str | None]:
    """Map what the fork shows for the head commit to a state, or return the reason it cannot."""
    if fork.error:
        return None, fork.error
    if fork.suite_status is not None:
        if fork.suite_status in RUNNING_STATUSES:
            return ForkState.RUNNING, None
        if fork.suite_status != "COMPLETED":
            return None, f"unexpected fork check suite status {fork.suite_status!r}"
        if fork.suite_conclusion == "SUCCESS":
            return ForkState.GREEN, None
        if fork.suite_conclusion in FAILED_CONCLUSIONS:
            return ForkState.FAILED, None
        return None, f"unexpected fork check suite conclusion {fork.suite_conclusion!r}"
    if fork.workflow_state is None:
        return None, "no fork run and the fork workflow state was not read"
    if fork.workflow_state in SETUP_WORKFLOW_STATES:
        return ForkState.SETUP_REQUIRED, None
    if fork.workflow_state == "active":
        return ForkState.AWAITING_PUSH, None
    return None, f"unexpected fork workflow state {fork.workflow_state!r}"


def has_job_started(job: dict[str, Any]) -> bool:
    # A job that never reached a runner -- queued, or cancelled while queued -- has no steps and a
    # `runner_id` of null or 0, but its `status` can be "completed" and its `started_at` set.
    return bool(job.get("runner_id")) or bool(job.get("steps"))


def is_started_project_ci_job(job: dict[str, Any], expected_names: set[str] | frozenset[str]) -> bool:
    """Whether a started, non-skipped job is outside the expected gate jobs."""
    return job["name"] not in expected_names and has_job_started(job) and job.get("conclusion") != "skipped"


def jobs_show_project_ci(jobs: Iterable[dict[str, Any]], now: datetime) -> bool:
    """
    Whether the jobs of a ci-amd.yml run show more than the gate deciding to skip.

    Any started job other than the gate and the ``GATED_RUN_JOB_NAMES`` jobs that was not skipped
    counts, and so does a gate job that is missing or duplicated, one of those jobs duplicated, or
    one of them running for
    longer than they ever need, which is how a renamed job doing project CI work under their name
    shows up. Jobs that no runner picked up do not count: a queued job reports its creation as
    ``started_at``, and a run cancelled by a newer push marks its never-started jobs completed.
    """
    jobs = list(jobs)
    gate_jobs = [job for job in jobs if job["name"] == GATE_JOB_NAME]
    if len(gate_jobs) != 1:
        return True
    if any(sum(job["name"] in names for job in jobs) > 1 for names in GATED_RUN_JOBS):
        return True
    expected_names = GATED_RUN_JOB_NAMES | {GATE_JOB_NAME}
    for job in jobs:
        if job["name"] not in expected_names or not has_job_started(job):
            continue
        started = parse_github_datetime(job.get("started_at") or "")
        completed = parse_github_datetime(job.get("completed_at") or "") or now
        if started is not None and completed - started > GATE_MAX_DURATION:
            return True
    return any(is_started_project_ci_job(job, expected_names) for job in jobs)


def is_gated_skip_run(jobs: Iterable[dict[str, Any]], now: datetime) -> bool:
    """
    Whether a completed ci-amd.yml run is only the gate leaving the pull request to fork CI.

    Such a run lists every project CI job as a skipped check on the pull request, next to the
    fork's result in the `Fork CI / Tests (AMD)` status. The gate and the check-run-needed job
    succeeded, CI passed reported as not run, and every other job was skipped.
    """
    jobs = list(jobs)
    if jobs_show_project_ci(jobs, now):
        return False
    succeeded = {GATE_JOB_NAME, CHECK_RUN_NEEDED_JOB_NAME, PROJECT_CI_NOT_RUN_JOB_NAME}
    if sorted(job["name"] for job in jobs if job["name"] in succeeded) != sorted(succeeded):
        return False
    return all(
        job.get("conclusion") == ("success" if job["name"] in succeeded else "skipped") for job in jobs
    )


def is_cancelled_gate_run(jobs: Iterable[dict[str, Any]], now: datetime) -> bool:
    """
    Whether a completed ci-amd.yml run was cancelled before it did any project CI work.

    A push soon after opening a pull request cancels the first run, often before its gate has
    decided, and the run that replaces it is the one left to fork CI. The cancelled run's jobs stay
    on the pull request as cancelled checks next to the fork's result. Only the gate and the jobs
    that also run in a gated run started, none failed, and at least one was cancelled.
    """
    jobs = list(jobs)
    if jobs_show_project_ci(jobs, now):
        return False
    conclusions = {job.get("conclusion") for job in jobs}
    return "cancelled" in conclusions and conclusions <= {"success", "skipped", "cancelled"}


def touches(files: Iterable[str], prefixes: tuple[str, ...]) -> bool:
    return any(path.startswith(prefixes) for path in files)


def changed_paths(entries: Iterable[dict[str, Any]]) -> list[str]:
    """
    Every path a changed-file listing touches.

    A rename lists only its new path as ``filename``; moving a file out of a CI-defining directory
    changes that directory too, so the old path counts as well.
    """
    paths = []
    for entry in entries:
        paths.append(entry["filename"])
        if entry.get("previous_filename"):
            paths.append(entry["previous_filename"])
    return paths


def describe_error(e: Exception) -> str:
    """
    The exception type and the first line of its message, for a Slack item.

    A failed `gh` call's message starts with its arguments, which for GraphQL hold the whole query,
    so only what `gh` reported is kept. A failure that persists gets the same text on every run, so
    its item is still posted once.
    """
    message = str(e).strip()
    failure = GH_FAILURE.search(message) if message.startswith("gh ") else None
    if failure:
        message = message[failure.end() :]
    first_line = message.splitlines()[0].strip() if message else ""
    text = f"{type(e).__name__}: {first_line}" if first_line else type(e).__name__
    return text if len(text) <= ERROR_TEXT_LIMIT else f"{text[: ERROR_TEXT_LIMIT - 1]}…"


def changes_ci_definition(files: Sequence[str], *, file_count: int | None = None) -> bool:
    """
    Whether a pull request's changed files can alter what its fork CI runs.

    :param file_count: entries in the listing, when ``files`` also holds the old paths of renames.
    """
    # GitHub lists at most 3000 files of a pull request; a longer one is not trusted.
    return (len(files) if file_count is None else file_count) >= PULL_REQUEST_FILES_CAP or any(
        (path.startswith(CI_DEFINING_PREFIXES) or path in CI_DEFINING_FILES)
        and not path.startswith(NOT_CI_DEFINING_PREFIXES)
        and path not in NOT_CI_DEFINING_FILES
        for path in files
    )


def has_ci_change(list_files: Callable[[], list[dict[str, Any]]]) -> bool:
    """
    Whether a pull request's file listing, renames included, changes CI-defining paths.

    :param list_files: the listing's call, made only when the answer is needed.
    """
    files = list_files()
    return changes_ci_definition(changed_paths(files), file_count=len(files))


def find_ci_files(list_files: Callable[[], list[dict[str, Any]]]) -> list[str]:
    """The CI-defining paths of a pull request's file listing, renames' old paths included."""
    return [
        path
        for path in dict.fromkeys(changed_paths(list_files()))
        if changes_ci_definition([path], file_count=1)
    ]


def _gate_event(pr: PullRequestSnapshot, repo: str) -> GateEvent:
    return GateEvent(
        event_name="pull_request",
        repository=repo,
        ref="",
        head_repository=pr.head_repo or "",
        author_login=pr.author_login,
        author_association=pr.author_association,
        created_at=pr.created_at,
        labels=pr.labels,
        ci_run_at=pr.ci_run_at,
    )


def status_state(status: tuple[str, str, str] | None) -> str | None:
    """The state the reconciler recorded in a commit status it posted, if it posted it."""
    if status is None:
        return None
    description, job_counts = split_job_counts(status[2])
    state = find_status_state(status[0], description)
    if job_counts is not None and state not in STATES_WITH_JOB_COUNTS:
        return None
    return state


def _set_status(
    plan: Plan,
    pr: PullRequestSnapshot,
    case: TurnCase,
    target_url: str,
    *,
    force: bool = False,
    job_counts: JobCounts | None = None,
) -> None:
    """:param job_counts: the fork run's job counts; None keeps the counts the status already shows."""
    if job_counts is None and pr.current_status is not None and status_state(pr.current_status) == case.state:
        job_counts = split_job_counts(pr.current_status[2])[1]
    desired = (STATUS_STATES[case.state], target_url, status_description(case, job_counts))
    if force or desired != pr.current_status:
        plan.status = desired


def _set_ci_passed(
    plan: Plan, pr: PullRequestSnapshot, case: TurnCase, base: BaseCheck | None, *, target_url: str
) -> None:
    """
    Report fork CI to the `CI passed` check the merge ruleset requires.

    Success is posted only for a trusted green run whose base is current enough; a gated pull
    request without the status cannot merge. A green run on an old base gets a pending status that
    says to rebase. A success that no longer holds for the head commit, such as a failed re-run in
    the fork, is overwritten so the pull request cannot merge on it.
    """
    if case.state == ForkState.GREEN.value and base is not None:
        if case.rebase:
            description = rebase_needed_description(base)
            if (pr.ci_passed_state, pr.ci_passed_description) != ("pending", description):
                plan.ci_passed = ("pending", target_url, description)
        elif pr.ci_passed_state != "success":
            plan.ci_passed = ("success", target_url, ci_passed_description(base, base_ref=pr.base_ref))
    elif pr.ci_passed_state == "success":
        plan.ci_passed = ("pending", target_url, CI_PASSED_REVOKED_DESCRIPTION)
    elif (
        pr.ci_passed_state == "failure"
        and pr.ci_passed_description in CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTIONS
    ):
        plan.ci_passed = ("pending", target_url, CI_PASSED_WAITING_FORK_CI_DESCRIPTION)


def _revoke_fork_ci_passed(plan: Plan, pr: PullRequestSnapshot, target_url: str) -> None:
    """
    Overwrite a `CI passed` success with `pending` until project CI passes, unless project CI earned it.

    The failure that asked a maintainer for `use project ci` is replaced too, once the label is there.
    """
    if should_withhold_for_project_ci(pr.ci_passed_state, pr.ci_passed_description):
        plan.ci_passed = ("pending", target_url, CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION)


def _fail_ci_passed_until_project_ci(
    plan: Plan, pr: PullRequestSnapshot, target_url: str, *, changes_ci: bool
) -> None:
    """
    Fail `CI passed` while the fork result cannot count, so the pull request shows what it waits for.

    Without a status GitHub lists the required check as expected and waiting, which reads as CI still
    running. A success project CI earned is kept.
    """
    if pr.ci_passed_state == "success" and pr.ci_passed_description == CI_PASSED_PROJECT_DESCRIPTION:
        return
    description = CI_PASSED_CHANGES_CI_DESCRIPTION if changes_ci else CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTION
    if (pr.ci_passed_state, pr.ci_passed_description) != ("failure", description):
        plan.ci_passed = ("failure", target_url, description)


def _set_ci_run_started(plan: Plan, pr: PullRequestSnapshot, fork: ForkObservation) -> None:
    """Report the `CI run started` check the merge rulesets require once the fork runs the head commit."""
    if fork.run_url and pr.ci_run_started_state != "success":
        plan.ci_run_started = ("success", fork.run_url, CI_RUN_STARTED_DESCRIPTION)


def _set_marker_comment(plan: Plan, pr: PullRequestSnapshot, body: str) -> None:
    if body != pr.marker_comment_body:
        plan.marker_comment = body


def is_new_failure(previous: Marker | None, new: Marker) -> bool:
    """
    Whether the fork run of a failed state is one the state comment did not show as failed yet.

    The first state comment notifies the author itself, so a pull request without one has no new
    failure. A re-run that fails again counts when both runs are known.
    """
    if previous is None or new.state != ForkState.FAILED.value:
        return False
    if previous.state != ForkState.FAILED.value or previous.sha != new.sha:
        return True
    return bool(previous.failed_run and new.failed_run and previous.failed_run != new.failed_run)


def classify(
    pr: PullRequestSnapshot,
    fork: ForkObservation,
    *,
    config: GateConfig | None,
    now: datetime,
    repo: str,
    find_bypass_run: Callable[[], str | None],
    changes_ci_files: Callable[[], bool],
    list_ci_files: Callable[[], list[str]] = lambda: [],
    compare_base: Callable[[], BaseCheck | None] = lambda: None,
    find_stale_base: Callable[[str], str | None] = lambda sha: None,
    jobs_reported: str | None = None,
    head_shared_across_bases: bool = False,
    find_gate_change: Callable[[], str | None] = lambda: None,
    find_failed_jobs: Callable[[], list[FailedJob] | None] = lambda: [],
    verify_head_repo_unavailable: Callable[[], bool] = lambda: False,
    job_counts: JobCounts | None = None,
) -> Plan:
    """
    Decide the mutations for one gated pull request.

    :param config: the gate configuration of the pull request's base branch; None when the base
        branch has no gate, so its gate job runs project CI.
    :param find_bypass_run: returns the project CI run that bypassed the gate, if any; only
        called for pull requests that the gate tampering check applies to.
    :param changes_ci_files: whether the pull request changes CI-defining paths; called before the
        fork state is observed unless the marker records the answer for the head commit and base,
        and before a green fork run is trusted unless the status already records it. It raises
        ``PullRequestChangedError`` when the head commit or the base moved while the files were
        listed, so that nothing is recorded for a commit the answer may not belong to.
    :param list_ci_files: the CI-defining files, which the state comment lists; called when a pull
        request needs project CI for them and the marker does not record them for the head commit
        and base yet. It raises as ``changes_ci_files`` does.
    :param compare_base: compares the head commit's base with the base branch, None when that
        cannot be read; called when a new head commit turns green or a green one was retargeted,
        and on later runs until it succeeds.
    :param find_stale_base: why a ``main`` commit a green fork run tested is now too old to merge
        on, None while it is not; called on every run of a green pull request to ``main``.
    :param jobs_reported: the completed fork run whose jobs are all reported as statuses, recorded
        in the marker so that later runs do not read its jobs again.
    :param head_shared_across_bases: another gated pull request has the same head commit and a
        different base, so their changed files differ but they share one commit status.
    :param find_gate_change: describes how the pull request changes the fork CI gate, or returns
        None; only called for pull requests that the gate tampering check applies to, once per
        head commit.
    :param find_failed_jobs: the jobs of the fork run that did not pass, None when they cannot be
        read; only called for a failed run that started. On None the state comment is left for the
        next run, so that a failed read does not drop the list from it.
    :param job_counts: the passed and cancelled jobs of the fork run, shown in `Fork CI / Tests
        (AMD)`; None when they are not known, which keeps the counts the status shows.
    """
    plan = Plan()
    labels = set(pr.labels)
    marker = pr.marker
    if pr.marker_error:
        plan.unknown.append(pr.marker_error)
        marker = None

    def release(state: ForkState) -> Plan:
        plan.remove_labels.append(LABEL_FORK_CI_REQUIRED)
        _enter_state(plan, pr, labels, state)
        since = marker.since if marker and marker.state == state.value else now
        _set_marker_comment(
            plan,
            pr,
            state_comment(Marker(state.value, pr.head_sha, since), run_url=None, base_ref=pr.base_ref),
        )
        checks_url = f"https://github.com/{repo}/pull/{pr.number}/checks"
        _set_status(
            plan,
            pr,
            find_turn_case(state.value),
            checks_url,
            force=state == ForkState.RELEASED,
        )
        # The pull request must not merge on the fork result once a maintainer moves it to project
        # CI. Revoked here, in the run that sees the label, rather than only by
        # ``report_project_ci_passed``, whose search lags behind a new label by minutes. A success
        # that project CI earned (a retried release after that pass posted it) is kept.
        if state == ForkState.RELEASED:
            _revoke_fork_ci_passed(plan, pr, checks_url)
        return plan

    if LABEL_USE_PROJECT_CI in labels:
        if LABEL_USE_FORK_CI in labels:
            plan.attention.append("carries both `use project ci` and `use fork ci`; project CI wins")
        return release(ForkState.RELEASED)

    if config is None:
        return release(ForkState.UNGATED)

    if pr.head_repo is None:
        if not verify_head_repo_unavailable():
            plan.unknown.append("head repository is unavailable due to GitHub API error; retrying")
            return plan
        plan.unknown.append("head repository no longer exists")
        return plan

    reason = decide(_gate_event(pr, repo), config).reason
    if reason in TAMPER_CHECKED_REASONS:
        bypass_run = find_bypass_run()
        if bypass_run is not None:
            _enter_state(plan, pr, labels, ForkState.GATE_BYPASSED)
            _set_status(plan, pr, find_turn_case(ForkState.GATE_BYPASSED.value), bypass_run)
            _set_marker_comment(
                plan,
                pr,
                state_comment(
                    Marker(ForkState.GATE_BYPASSED.value, pr.head_sha, now),
                    fork=pr.head_repo,
                    run_url=bypass_run,
                ),
            )
            plan.new_comments.append(tamper_close_comment(run_url=bypass_run))
            plan.close = True
            plan.attention.append(f"closed for gate tampering (author @{pr.author_login}, run {bypass_run})")
            return plan

    # A closing state in the marker of an open pull request that was not reopened since means that
    # posting the explanation or closing failed on an earlier run: finish the closure. Only a
    # maintainer's reopen lifts a closure for gate tampering, as for the tampering check itself.
    reopened_since_closing = {
        ForkState.CLOSED.value: pr.last_reopened_by_anyone_at,
        ForkState.GATE_BYPASSED.value: pr.last_reopened_at,
        ForkState.GATE_MODIFIED.value: max(
            (t for t in (pr.last_reopened_by_anyone_at, pr.last_reopened_at) if t is not None),
            default=None,
        ),
    }
    if marker and marker.state in reopened_since_closing:
        reopened = reopened_since_closing[marker.state]
        if reopened is None or reopened <= marker.since:
            _enter_state(plan, pr, labels, ForkState(marker.state))
            if plan.state == ForkState.CLOSED:
                comment = inactivity_close_comment(days=config.close_after_days, fork=pr.head_repo)
            elif plan.state == ForkState.GATE_MODIFIED:
                comment = gate_modified_close_comment(change=None)
            else:
                # The status written with the marker links the run that bypassed the gate.
                bypass_url = (
                    pr.current_status[1]
                    if pr.current_status and status_state(pr.current_status) == ForkState.GATE_BYPASSED.value
                    else f"https://github.com/{repo}/pull/{pr.number}/checks"
                )
                comment = tamper_close_comment(run_url=bypass_url)
            plan.new_comments.append(comment)
            plan.close = True
            return plan

    # What the state comment records about the head commit, unless a retarget since the state began
    # changed what the pull request changes.
    head_marker = (
        marker
        if marker is not None
        and marker.sha == pr.head_sha
        and (pr.last_base_change_at is None or pr.last_base_change_at < marker.since)
        else None
    )

    # A pull request whose CI runs in a fork must not change the gate that sent it there. Checked
    # once per head commit: the marker records a head commit as checked only when the check ran
    # for it (not while `use fork ci` exempted it). A maintainer's reopen of one closed for it
    # leaves the marker at gate_modified, so reopening without restoring the gate closes it again;
    # `use project ci` is the way to accept the change.
    gate_checked = reason in TAMPER_CHECKED_REASONS
    if gate_checked and not (head_marker is not None and head_marker.gate_checked):
        change = find_gate_change()
        if change is not None:
            _enter_state(plan, pr, labels, ForkState.GATE_MODIFIED)
            _set_status(
                plan,
                pr,
                find_turn_case(ForkState.GATE_MODIFIED.value),
                f"https://github.com/{repo}/pull/{pr.number}/files",
            )
            _set_marker_comment(
                plan,
                pr,
                state_comment(
                    Marker(ForkState.GATE_MODIFIED.value, pr.head_sha, now), fork=pr.head_repo, run_url=None
                ),
            )
            plan.new_comments.append(gate_modified_close_comment(change=change))
            plan.close = True
            plan.attention.append(
                f"closed for changing the fork CI gate (author @{pr.author_login}): {change}"
            )
            return plan

    def enter_needs_project_ci(*, changes_ci: bool) -> Plan:
        ci_files: tuple[str, ...] | None = None
        ci_files_more = 0
        if changes_ci and head_marker is not None and head_marker.ci_files is not None:
            ci_files, ci_files_more = head_marker.ci_files, head_marker.ci_files_more
        elif changes_ci:
            paths = list_ci_files()
            ci_files = tuple(shorten_ci_path(path) for path in paths[:MAX_LISTED_CI_FILES])
            ci_files_more = max(len(paths) - MAX_LISTED_CI_FILES, 0)
        _enter_state(plan, pr, labels, ForkState.NEEDS_PROJECT_CI)
        author_draft = _is_author_draft(pr)
        _set_status(
            plan,
            pr,
            find_turn_case(ForkState.NEEDS_PROJECT_CI.value, author_draft=author_draft),
            f"https://github.com/{repo}/pull/{pr.number}/files",
        )
        _fail_ci_passed_until_project_ci(
            plan, pr, f"https://github.com/{repo}/pull/{pr.number}/files", changes_ci=changes_ci
        )
        since = (
            head_marker.since
            if head_marker is not None and head_marker.state == ForkState.NEEDS_PROJECT_CI.value
            else now
        )
        new_marker = Marker(
            ForkState.NEEDS_PROJECT_CI.value,
            pr.head_sha,
            since,
            jobs=jobs_reported,
            gate_checked=gate_checked,
            changes_ci=changes_ci,
            ci_files=ci_files,
            ci_files_more=ci_files_more,
        )
        _set_marker_comment(
            plan,
            pr,
            state_comment(
                new_marker,
                fork=pr.head_repo,
                run_url=None,
                base_ref=pr.base_ref,
                author_draft=author_draft,
            ),
        )
        return plan

    # A fork run executes the CI-defining files the pull request changes, so its result is not used
    # for such a head commit; its job statuses still show for information.
    recorded_changes_ci = head_marker.changes_ci if head_marker is not None else None
    listed_now = recorded_changes_ci is None
    if changes_ci_files() if listed_now else recorded_changes_ci:
        return enter_needs_project_ci(changes_ci=True)
    if head_shared_across_bases:
        # One commit status cannot hold a result per base, and the other pull request's base may
        # make the same head commit change CI-defining files; both wait for a maintainer instead.
        if head_marker is None or head_marker.state != ForkState.NEEDS_PROJECT_CI.value:
            plan.attention.append(
                "another gated pull request to a different base has the same head commit, so its "
                "CI-defining changes cannot be told apart; review and add `use project ci` to verify"
            )
        return enter_needs_project_ci(changes_ci=False)

    state, unknown_reason = observe_fork_state(fork, marker)
    if state is None:
        plan.unknown.append(unknown_reason or "unknown fork state")
        return plan
    refresh_status = False
    base = head_marker.base if head_marker is not None else None
    if state == ForkState.GREEN:
        retargeted_since_status = pr.last_base_change_at is not None and (
            pr.status_created_at is None or pr.status_created_at <= pr.last_base_change_at
        )
        # The marker is in a comment, so before a green run counts, its answer is confirmed by the
        # commit status, which only apache/airflow's own tokens write, or the files are listed again.
        confirmed = listed_now or (
            status_state(pr.current_status) == ForkState.GREEN.value and not retargeted_since_status
        )
        if not confirmed and changes_ci_files():
            return enter_needs_project_ci(changes_ci=True)
        # The tested base is compared with the base branch, so a comparison recorded before the pull
        # request was last retargeted is made again. The status is written again, even unchanged,
        # to record when.
        if retargeted_since_status:
            refresh_status = status_state(pr.current_status) == ForkState.GREEN.value
            base = None
        if base is None:
            base = compare_base()
            if base is None:
                plan.unknown.append(
                    f"fork CI is green, but the head commit could not be compared with `{pr.base_ref}`, "
                    "so `CI passed` waits for the next run"
                )
        if base is not None and pr.base_ref == "main":
            try:
                stale = find_stale_base(base.sha)
            except MainUnreadableError:
                # The judgement is not in the marker, so an earlier rebase request is kept from the
                # status, or the next write would restore `CI passed` on the base it found stale.
                stale = (
                    find_rebase_reason(pr.ci_passed_description) if pr.ci_passed_state == "pending" else None
                )
            if stale:
                base = replace(base, stale=stale)
    plan.state = state
    since = head_marker.since if head_marker is not None and head_marker.state == state.value else now

    if marker and marker.state == ForkState.SETUP_REQUIRED.value and state == ForkState.AWAITING_PUSH:
        plan.new_comments.append(nudge_comment(fork=pr.head_repo))
    # A new comment, because the edited state comment would not notify the author that fork CI they
    # had working stopped running. In needs_project_ci fork CI was not followed, so it is not known to
    # have worked.
    if (
        marker
        and marker.state
        not in (ForkState.SETUP_REQUIRED.value, ForkState.CLOSED.value, ForkState.NEEDS_PROJECT_CI.value)
        and state == ForkState.SETUP_REQUIRED
    ):
        plan.new_comments.append(
            workflow_disabled_comment(fork=pr.head_repo, workflow_state=fork.workflow_state)
        )

    inactive_for_closing = pr.last_comment_at is None or now - pr.last_comment_at >= timedelta(
        days=config.close_after_days
    )
    if (
        state in CLOSABLE_STATES
        and now - since >= timedelta(days=config.close_after_days)
        and inactive_for_closing
    ):
        _enter_state(plan, pr, labels, ForkState.CLOSED)
        _set_marker_comment(
            plan,
            pr,
            state_comment(
                Marker(ForkState.CLOSED.value, pr.head_sha, now, gate_checked=gate_checked),
                fork=pr.head_repo,
                run_url=None,
            ),
        )
        comment = inactivity_close_comment(days=config.close_after_days, fork=pr.head_repo or "")
        plan.new_comments.append(comment)
        plan.close = True
        return plan

    _enter_state(plan, pr, labels, state)

    target_url = fork.run_url or fork_actions_url(pr.head_repo)
    startup_failure = state == ForkState.FAILED and fork.suite_conclusion == "STARTUP_FAILURE"
    cancelled = state == ForkState.FAILED and fork.suite_conclusion == "CANCELLED"
    # A run cancelled after some of its jobs failed or timed out has a result to fix, not just one
    # to re-run.
    early_failed_jobs: list[FailedJob] | None = None
    cancelled_jobs_unread = False
    if cancelled and fork.run_id is not None:
        early_failed_jobs = find_failed_jobs()
        cancelled_jobs_unread = early_failed_jobs is None
        if early_failed_jobs and any(job.conclusion in ("failure", "timed_out") for job in early_failed_jobs):
            cancelled = False
    author_draft = _is_author_draft(pr)
    case = find_turn_case(
        state.value,
        author_draft=author_draft,
        startup_failure=startup_failure,
        cancelled=cancelled,
        base=base,
    )
    _set_status(
        plan,
        pr,
        case,
        target_url,
        force=refresh_status,
        job_counts=job_counts,
    )
    _set_ci_passed(plan, pr, case, base, target_url=target_url)
    _set_ci_run_started(plan, pr, fork)
    green = state == ForkState.GREEN
    lists_failed_jobs = state == ForkState.FAILED and not startup_failure and fork.run_id is not None
    new_marker = Marker(
        state.value,
        pr.head_sha,
        since,
        base=base if green else None,
        jobs=jobs_reported,
        failed_run=f"{fork.run_id}:{fork.run_attempt}" if lists_failed_jobs else None,
        gate_checked=gate_checked,
        changes_ci=False,
    )
    # Posted only with the state comment that records this failed run: a run that keeps the old
    # state comment would otherwise post it again every time.
    notice = (
        failure_notice_comment(
            case, sha=pr.head_sha, run_url=fork.run_url, failed_run=new_marker.failed_run, fork=pr.head_repo
        )
        if not cancelled and is_new_failure(marker, new_marker)
        else None
    )

    def render(marker: Marker, failed_jobs: list[FailedJob]) -> str:
        return state_comment(
            marker,
            fork=pr.head_repo,
            run_url=fork.run_url,
            base_ref=pr.base_ref,
            author_draft=author_draft,
            startup_failure=startup_failure,
            cancelled=cancelled,
            failed_jobs=failed_jobs,
        )

    if cancelled_jobs_unread:
        # Until the jobs are read it is not known whether the run failed. A state comment recording
        # it as cancelled would keep the failure notice from being posted once they are.
        return plan
    failed_jobs: list[FailedJob] | None = []
    if lists_failed_jobs:
        # A finished run's jobs do not change, so the list already in the comment still holds.
        if (
            marker == new_marker
            and pr.marker_comment_body is not None
            and strip_failed_job_list(pr.marker_comment_body) == render(new_marker, [])
        ):
            return plan
        failed_jobs = early_failed_jobs if early_failed_jobs is not None else find_failed_jobs()
    if failed_jobs is None:
        # Only a comment that already shows this head as failed is worth keeping; anything else
        # describes a state the pull request is no longer in.
        if marker and marker.state == ForkState.FAILED.value and marker.sha == pr.head_sha:
            return plan
        failed_jobs = []
        # Without a list, the next run reads the jobs again.
        new_marker = replace(new_marker, failed_run=None)
    if notice is not None:
        plan.new_comments.append(notice)
    _set_marker_comment(plan, pr, render(new_marker, failed_jobs))
    return plan


# ---------------------------------------------------------------------------------------------
# GitHub data gathering
# ---------------------------------------------------------------------------------------------

DISCOVERY_QUERY = """
query($q: String!, $cursor: String, $first: Int = 100) {
  search(type: ISSUE, first: $first, after: $cursor, query: $q) {
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest {
      number createdAt authorAssociation baseRefName headRefName headRefOid
      author { login }
      headRepository { nameWithOwner }
      labels(first: 50) { nodes { name } }
      timelineItems(
        last: 100,
        itemTypes: [UNLABELED_EVENT, REOPENED_EVENT, BASE_REF_CHANGED_EVENT]
      ) {
        pageInfo { hasPreviousPage }
        nodes {
          __typename
          ... on UnlabeledEvent { createdAt label { name } }
          ... on ReopenedEvent { createdAt }
          ... on BaseRefChangedEvent { createdAt }
        }
      }
      commits(last: 1) { nodes { commit {
        oid
        status {
          context(name: "%(context)s") { state description }
          forkStatus: context(name: "%(fork_status)s") {
            state description targetUrl createdAt
          }
        }
      } } }
    } }
  }
}
"""

PASS_TWO_FIELDS = """
fragment PassTwoFields on PullRequest {
      number id isDraft createdAt authorAssociation baseRefName headRefName headRefOid
      author { login }
      headRepository { nameWithOwner }
      labels(first: 50) { nodes { name } }
      timelineItems(
        last: 100,
        itemTypes: [
          CONVERT_TO_DRAFT_EVENT, UNLABELED_EVENT, REOPENED_EVENT, BASE_REF_CHANGED_EVENT,
          READY_FOR_REVIEW_EVENT
        ]
      ) {
        pageInfo { hasPreviousPage }
        nodes {
          __typename
          ... on ConvertToDraftEvent { createdAt actor { login } }
          ... on UnlabeledEvent { createdAt label { name } }
          ... on ReopenedEvent { createdAt actor { login } }
          ... on BaseRefChangedEvent { createdAt previousRefName currentRefName }
          ... on ReadyForReviewEvent { createdAt }
        }
      }
      latestComments: comments(last: 10) {
        nodes { createdAt author { login } }
      }
      latestReviews: reviews(last: 10) {
        nodes {
          createdAt
          author { login }
          comments(last: 10) {
            nodes { createdAt author { login } }
          }
        }
      }
      turnReviews: reviews(last: %(turn_reviews)d) {
        nodes { submittedAt state author { login } authorAssociation }
      }
      commits(last: 1) { nodes { commit {
        oid
        status {
          context(name: "%(context)s") { state targetUrl description createdAt }
          ciPassed: context(name: "%(ci_passed)s") { state description }
          ciRunStarted: context(name: "%(ci_run_started)s") { state }
        }
      } } }
      comments(first: 100) {
        pageInfo { hasNextPage endCursor }
        nodes { databaseId body createdAt author { login } }
      }
}
"""

PASS_TWO_QUERY = (
    """
query($q: String!, $cursor: String) {
  search(type: ISSUE, first: %(page)d, after: $cursor, query: $q) {
    pageInfo { hasNextPage endCursor }
    nodes { ...PassTwoFields }
  }
}
"""
    + PASS_TWO_FIELDS
)

PULL_REQUESTS_BY_NUMBER_QUERY = (
    """
query($owner: String!, $name: String!) {
  repository(owner: $owner, name: $name) { %(pull_requests)s }
}
"""
    + PASS_TWO_FIELDS
)

PASS_TWO_CONTEXTS = {
    "context": STATUS_CONTEXT,
    "ci_passed": CI_PASSED_CONTEXT,
    "ci_run_started": CI_RUN_STARTED_CONTEXT,
    "turn_reviews": TURN_REVIEWS_READ,
}


def _labels(node: dict[str, Any]) -> tuple[str, ...]:
    return tuple(label["name"] for label in (node.get("labels") or {}).get("nodes") or [])


def _login(node: dict[str, Any] | None) -> str:
    return (node or {}).get("login") or ""


def find_marker_comment(
    comments: Iterable[dict[str, Any]],
) -> tuple[Marker | None, int, str, str | None] | None:
    """
    Return ``(marker, comment id, body, parse error)`` of the state comment, None if not among these.

    The state comment is the earliest bot comment with a marker: the reconciler creates it on
    first contact and only edits it afterwards. Later ones may come from other workflows that echo
    pull-request-controlled text, so they are never trusted.
    """
    for comment in comments:
        if not _is_bot(_login(comment.get("author"))):
            continue
        try:
            parsed = parse_marker(comment["body"])
        except ValueError as e:
            return None, comment["databaseId"], comment["body"], str(e)
        if parsed is not None:
            return parsed, comment["databaseId"], comment["body"], None
    return None


def parse_pull_request(node: dict[str, Any]) -> PullRequestSnapshot:
    last_draft_actor = None
    last_unlabel = None
    last_reopened = None
    last_reopened_by_anyone = None
    last_base_change = None
    last_comment_at = None
    last_maintainer_review_at = None
    last_maintainer_review_state = None
    last_author_activity_at = None
    last_ready_for_review_at = None
    author = _login(node.get("author")).casefold()
    base_changes = []
    for item in (node.get("timelineItems") or {}).get("nodes") or []:
        if item["__typename"] == "ConvertToDraftEvent":
            last_draft_actor = _login(item.get("actor"))
        elif item["__typename"] == "BaseRefChangedEvent":
            last_base_change = parse_github_datetime(item["createdAt"])
            if last_base_change is not None:
                base_changes.append(
                    (last_base_change, item.get("previousRefName") or "", item.get("currentRefName") or "")
                )
        elif item["__typename"] == "ReopenedEvent":
            last_reopened_by_anyone = parse_github_datetime(item["createdAt"])
            # Only a reopen by someone else counts for the gate tampering check: an author closing
            # and reopening their own pull request must not hide a tampered run from it.
            if _login(item.get("actor")).casefold() != _login(node.get("author")).casefold():
                last_reopened = last_reopened_by_anyone
        elif item["__typename"] == "ReadyForReviewEvent":
            last_ready_for_review_at = parse_github_datetime(item["createdAt"])
        elif item["__typename"] == "UnlabeledEvent":
            label = (item.get("label") or {}).get("name")
            if label == LABEL_USE_PROJECT_CI:
                last_unlabel = parse_github_datetime(item["createdAt"])

    for c in (node.get("latestComments") or {}).get("nodes") or []:
        if not _is_bot(_login(c.get("author"))) and c.get("createdAt"):
            t = parse_github_datetime(c["createdAt"])
            if t is not None:
                last_comment_at = max(filter(None, (last_comment_at, t)), default=t)
                if _login(c.get("author")).casefold() == author:
                    last_author_activity_at = max(filter(None, (last_author_activity_at, t)), default=t)

    for r in (node.get("latestReviews") or {}).get("nodes") or []:
        if not _is_bot(_login(r.get("author"))) and r.get("createdAt"):
            t = parse_github_datetime(r["createdAt"])
            if t is not None:
                last_comment_at = max(filter(None, (last_comment_at, t)), default=t)
        for rc in (r.get("comments") or {}).get("nodes") or []:
            if not _is_bot(_login(rc.get("author"))) and rc.get("createdAt"):
                t = parse_github_datetime(rc["createdAt"])
                if t is not None:
                    last_comment_at = max(filter(None, (last_comment_at, t)), default=t)

    # A pending review has no `submittedAt`; `createdAt` would be when it was started.
    for r in (node.get("turnReviews") or {}).get("nodes") or []:
        login = _login(r.get("author"))
        t = parse_github_datetime(r.get("submittedAt") or "")
        if t is None or _is_bot(login) or r.get("state") == "DISMISSED":
            continue
        if login.casefold() == author:
            last_author_activity_at = max(filter(None, (last_author_activity_at, t)), default=t)
        elif r.get("authorAssociation") in TRUSTED_ASSOCIATIONS and (
            last_maintainer_review_at is None or t >= last_maintainer_review_at
        ):
            last_maintainer_review_at, last_maintainer_review_state = t, r.get("state")

    current_status = None
    status_created_at = None
    ci_passed_state = None
    ci_passed_description = None
    ci_run_started_state = None
    commits = (node.get("commits") or {}).get("nodes") or []
    head_status_unread = bool(commits) and commits[0]["commit"].get("oid") != node["headRefOid"]
    if commits and not head_status_unread:
        status = commits[0]["commit"].get("status") or {}
        if status.get("ciPassed"):
            ci_passed_state = status["ciPassed"]["state"].lower()
            ci_passed_description = status["ciPassed"].get("description")
        if status.get("ciRunStarted"):
            ci_run_started_state = status["ciRunStarted"]["state"].lower()
        context = status.get("context")
        if context:
            current_status = (
                context["state"].lower(),
                context["targetUrl"] or "",
                context["description"] or "",
            )
            status_created_at = parse_github_datetime(context.get("createdAt") or "")

    comments = node.get("comments") or {}
    for c in comments.get("nodes") or []:
        if not _is_bot(_login(c.get("author"))) and c.get("createdAt"):
            t = parse_github_datetime(c["createdAt"])
            last_comment_at = max(filter(None, (last_comment_at, t)), default=t)
            if t is not None and _login(c.get("author")).casefold() == author:
                last_author_activity_at = max(filter(None, (last_author_activity_at, t)), default=t)
    found = find_marker_comment(comments.get("nodes") or [])
    page_info = comments.get("pageInfo") or {}
    comments_cursor = page_info.get("endCursor") if found is None and page_info.get("hasNextPage") else None
    marker = marker_id = marker_body = marker_error = None
    if found is not None:
        marker, marker_id, marker_body, marker_error = found

    head_repo = (node.get("headRepository") or {}).get("nameWithOwner")
    return PullRequestSnapshot(
        number=node["number"],
        node_id=node["id"],
        is_draft=node["isDraft"],
        labels=_labels(node),
        author_login=_login(node.get("author")),
        author_association=node["authorAssociation"],
        created_at=parse_github_datetime(node["createdAt"]),  # type: ignore[arg-type]
        head_sha=node["headRefOid"],
        head_repo=head_repo,
        base_ref=node["baseRefName"],
        head_ref=node["headRefName"],
        last_draft_actor=last_draft_actor,
        last_project_ci_unlabel_at=last_unlabel,
        last_reopened_at=last_reopened,
        last_reopened_by_anyone_at=last_reopened_by_anyone,
        last_base_change_at=last_base_change,
        last_comment_at=last_comment_at,
        last_maintainer_review_at=last_maintainer_review_at,
        last_maintainer_review_state=last_maintainer_review_state,
        last_author_activity_at=last_author_activity_at,
        last_ready_for_review_at=last_ready_for_review_at,
        base_changes=tuple(base_changes),
        current_status=current_status,
        status_created_at=status_created_at,
        ci_passed_state=ci_passed_state,
        ci_passed_description=ci_passed_description,
        ci_run_started_state=ci_run_started_state,
        marker=marker,
        marker_comment_id=marker_id,
        marker_comment_body=marker_body,
        marker_error=marker_error,
        comments_cursor=comments_cursor,
        head_status_unread=head_status_unread,
    )


PROJECT_CI_RUNS_QUERY = """
query($q: String!, $cursor: String, $first: Int = 50) {
  search(type: ISSUE, first: $first, after: $cursor, query: $q) {
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest {
      number headRefOid
      commits(last: 1) { nodes { commit {
        oid
        status { context(name: "%(context)s") { state } }
        checkSuites(first: 30, filterBy: {appId: %(app_id)d}) { nodes {
          createdAt conclusion
          workflowRun { url event workflow { resourcePath } }
        } }
      } } }
    } }
  }
}
"""


def find_project_ci_run_url(node: dict[str, Any]) -> str | None:
    """
    The latest project CI pull_request run of a pull request's head commit that still needs `CI run started`.

    None when the commit already has the status, when its latest run has not started because it waits
    for a maintainer's approval or there is none yet, and when the last commit listed is not the head:
    GitHub orders the commit list by date, so after a rebase that keeps old dates it can be another one,
    and ``read_project_ci_run_url`` reads the head instead.
    """
    if not is_head_listed(node):
        return None
    commit = node["commits"]["nodes"][0]["commit"]
    if ((commit.get("status") or {}).get("context") or {}).get("state") == "SUCCESS":
        return None
    runs = [
        suite
        for suite in (commit.get("checkSuites") or {}).get("nodes") or []
        if (run := suite.get("workflowRun") or {}).get("event") == "pull_request"
        and _workflow_file((run.get("workflow") or {}).get("resourcePath")) in PROJECT_CI_WORKFLOW_FILES
    ]
    if not runs:
        return None
    latest = max(runs, key=lambda suite: suite["createdAt"])
    if latest.get("conclusion") == "ACTION_REQUIRED":
        return None
    return latest["workflowRun"]["url"]


def is_head_listed(node: dict[str, Any]) -> bool:
    commits = (node.get("commits") or {}).get("nodes") or []
    return bool(commits) and commits[0]["commit"].get("oid") == node.get("headRefOid")


def read_project_ci_run_url(client: GitHubClient, repo: str, head_sha: str) -> str | None:
    """``find_project_ci_run_url`` for a head commit the search did not list, read from REST."""
    statuses = client.rest_get(
        f"repos/{repo}/commits/{head_sha}/status?per_page=100", paginate=True, items_key="statuses"
    )
    if any(
        status["context"] == CI_RUN_STARTED_CONTEXT and status["state"] == "success" for status in statuses
    ):
        return None
    # Newest first, and across every workflow: which one runs CI depends on the base branch.
    runs = [
        run
        for run in client.rest_get(
            f"repos/{repo}/actions/runs?event=pull_request&head_sha={head_sha}&per_page=100"
        ).get("workflow_runs", [])
        if _workflow_file(run.get("path")) in PROJECT_CI_WORKFLOW_FILES
    ]
    if not runs or runs[0].get("conclusion") == "action_required":
        return None

    latest = runs[0]
    if _workflow_file(latest.get("path")) == CI_WORKFLOW_FILE:
        jobs = client.get_run_jobs(repo, latest["id"])
        expected_names = GATED_RUN_JOB_NAMES | {GATE_JOB_NAME}
        if not any(is_started_project_ci_job(job, expected_names) for job in jobs):
            return None

    return latest["html_url"]


def report_project_ci_runs_started(
    client: GitHubClient, *, repo: str, skip: Collection[int], budget: int = MAX_CI_RUN_STARTED_PER_RUN
) -> list[int]:
    """
    Report `CI run started` for open pull requests whose CI runs in apache/airflow; return their numbers.

    :param skip: the pull requests this run treated as gated, which get the status from their fork
        run instead; the search index can still list one without `fork ci required`.
    """
    reported: list[int] = []
    for node in _search(
        client,
        PROJECT_CI_RUNS_QUERY % {"context": CI_RUN_STARTED_CONTEXT, "app_id": GITHUB_ACTIONS_APP_ID},
        f'repo:{repo} is:pr is:open -label:"{LABEL_FORK_CI_REQUIRED}" sort:updated-desc',
    ):
        if len(reported) >= budget:
            console_print(f"[info]`{CI_RUN_STARTED_CONTEXT}` of more pull requests left for the next run[/]")
            break
        if node["number"] in skip:
            continue
        run_url = (
            find_project_ci_run_url(node)
            if is_head_listed(node)
            else read_project_ci_run_url(client, repo, node["headRefOid"])
        )
        if run_url is None:
            continue
        if is_head_listed(node):
            run_url = read_project_ci_run_url(client, repo, node["headRefOid"])
            if run_url is None:
                continue
        client.set_status(
            node["number"],
            node["headRefOid"],
            "success",
            run_url,
            CI_RUN_STARTED_PROJECT_DESCRIPTION,
            context=CI_RUN_STARTED_CONTEXT,
        )
        reported.append(node["number"])
    return reported


PROJECT_CI_PASSED_QUERY = """
query($q: String!, $cursor: String, $first: Int = 50) {
  search(type: ISSUE, first: $first, after: $cursor, query: $q) {
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest {
      number headRefOid
      commits(last: 1) { nodes { commit {
        oid
        status { context(name: "%(context)s") { state description } }
        checkSuites(first: 100, filterBy: {appId: %(app_id)d}) { nodes {
          createdAt status conclusion
          workflowRun { url event workflow { resourcePath } }
          checkRuns(first: 10, filterBy: {checkName: "%(context)s"}) { nodes { name conclusion } }
          cancelled: checkRuns(first: 1, filterBy: {checkName: "%(cancelled)s"}) { totalCount }
          notRun: checkRuns(first: 1, filterBy: {checkName: "%(not_run)s"}) { totalCount }
        } }
      } } }
    } }
  }
}
"""


PROJECT_CI_HEADS_QUERY = """
query($q: String!, $cursor: String, $first: Int = 100) {
  search(type: ISSUE, first: $first, after: $cursor, query: $q) {
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest { headRefOid } }
  }
}
"""


def find_project_ci_passed_url(node: dict[str, Any]) -> str | None:
    """
    The latest project CI pull_request run's URL when its `CI passed` job succeeded on the head commit.

    The job reports under another name when the run was cancelled or left to fork CI; such a run
    does not count, nor does it hide an older run's result. A re-run keeps its check suite, so a suite that
    also has the exact `CI passed` check run is judged by that one, its latest attempt.
    None also when the last commit listed is not the head; ``read_project_ci_passed_url`` reads that.
    """
    if not is_head_listed(node):
        return None
    suites = [
        suite
        for suite in (node["commits"]["nodes"][0]["commit"].get("checkSuites") or {}).get("nodes") or []
        if (run := suite.get("workflowRun") or {}).get("event") == "pull_request"
        and _workflow_file((run.get("workflow") or {}).get("resourcePath")) in PROJECT_CI_WORKFLOW_FILES
    ]
    suites = [
        suite
        for suite in suites
        if suite["checkRuns"]["nodes"]
        or not (
            suite["cancelled"]["totalCount"]
            or suite["notRun"]["totalCount"]
            or (suite["status"], suite["conclusion"]) == ("COMPLETED", "CANCELLED")
        )
    ]
    latest = max(suites, key=lambda suite: suite["createdAt"], default=None)
    if latest and any(
        check["name"] == CI_PASSED_CONTEXT and check["conclusion"] == "SUCCESS"
        for check in latest["checkRuns"]["nodes"]
    ):
        return latest["workflowRun"]["url"]
    return None


def read_project_ci_passed_url(client: GitHubClient, repo: str, head_sha: str) -> str | None:
    """``find_project_ci_passed_url`` for a head commit the search did not list, read from REST."""
    runs = [
        run
        for run in client.rest_get(
            f"repos/{repo}/actions/runs?event=pull_request&head_sha={head_sha}&per_page=100"
        ).get("workflow_runs", [])
        if _workflow_file(run.get("path")) in PROJECT_CI_WORKFLOW_FILES
    ]
    if not runs:
        return None

    def get_check_runs(name: str) -> list[dict[str, Any]]:
        return client.rest_get(
            f"repos/{repo}/commits/{head_sha}/check-runs?check_name={quote(name)}&filter=latest&per_page=100"
        ).get("check_runs", [])

    passed_checks = get_check_runs(CI_PASSED_CONTEXT)
    skipped_suites = {
        check["check_suite"]["id"]
        for name in (CI_PASSED_CANCELLED_JOB_NAME, PROJECT_CI_NOT_RUN_JOB_NAME)
        for check in get_check_runs(name)
    } - {check["check_suite"]["id"] for check in passed_checks}
    passed_suites = {check["check_suite"]["id"] for check in passed_checks}
    # Cancelled before any job started, the run has no check run at all.
    skipped_suites |= {
        run["check_suite_id"]
        for run in runs
        if (run["status"], run["conclusion"]) == ("completed", "cancelled")
        and run["check_suite_id"] not in passed_suites
    }
    run = next((run for run in runs if run["check_suite_id"] not in skipped_suites), None)
    if run and any(
        check["name"] == CI_PASSED_CONTEXT
        and check["conclusion"] == "success"
        and check["check_suite"]["id"] == run["check_suite_id"]
        for check in passed_checks
    ):
        return run["html_url"]
    return None


def is_unchanged_without_project_ci(client: GitHubClient, repo: str, pr: PullRequestSnapshot) -> bool:
    """
    Whether the pull request, read live, still has the head commit and no `use project ci`.

    The search that lists labelled pull requests lags behind a new label by minutes, and a snapshot
    may predate it, so a fork `success` is only posted after this read. The open pull requests of the
    same head branch are read too, since they share the commit status. Listing by branch is what
    finds fork pull requests; a duplicate pull request from another branch at the same commit is not.
    """
    live = client.rest_get(f"repos/{repo}/pulls/{pr.number}")
    if live["head"]["sha"] != pr.head_sha:
        return False
    owner = (pr.head_repo or "").split("/", 1)[0]
    same_branch = client.rest_get(
        f"repos/{repo}/pulls?state=open&per_page=100&head={quote(f'{owner}:{pr.head_ref}', safe=':')}"
    )
    return all(
        LABEL_USE_PROJECT_CI not in {label["name"] for label in pull_request["labels"]}
        for pull_request in [live, *same_branch]
    )


def project_ci_authorized_at(
    client: GitHubClient,
    repo: str,
    pr_number: int,
    *,
    author_login: str,
    author_association: str,
) -> datetime | None:
    """
    Return the latest authorized project CI label application time.

    The label is authorized when its latest actor has write permission or higher, or is the pull
    request's own author with a trusted association: such an author's pull request runs project CI
    unless they opted it into fork CI themselves (`[pilot]` or `use fork ci`), so the label only
    undoes their own opt-in.
    """
    events = client.rest_get(
        f"repos/{repo}/issues/{pr_number}/events?per_page=100",
        paginate=True,
    )
    relevant = [
        event
        for event in events
        if event.get("event") in ("labeled", "unlabeled")
        and (event.get("label") or {}).get("name") == LABEL_USE_PROJECT_CI
    ]
    if not relevant:
        return None

    latest = max(
        relevant,
        key=lambda event: (event["created_at"], event["id"]),
    )
    if latest["event"] != "labeled":
        return None

    actor = (latest.get("actor") or {}).get("login")
    if not actor:
        return None

    if actor.lower() == author_login.lower() and author_association in TRUSTED_ASSOCIATIONS:
        return _parse_label_time(latest)
    try:
        permission = client.rest_get(f"repos/{repo}/collaborators/{quote(actor, safe='')}/permission")
    except GitHubError as error:
        if error.http_status == 404:
            return None
        raise
    if permission.get("permission") not in ("write", "maintain", "admin"):
        return None
    return _parse_label_time(latest)


def _parse_label_time(event: dict[str, Any]) -> datetime:
    authorized_at = parse_github_datetime(event["created_at"])
    if authorized_at is None:
        raise ValueError("Invalid project CI label timestamp")
    return authorized_at


def is_project_ci_rerun_authorized(
    client: GitHubClient,
    repo: str,
    pr_number: int,
    *,
    author_login: str,
    author_association: str,
) -> bool:
    """Whether the latest project CI label is authorized, as `project_ci_authorized_at` decides."""
    return (
        project_ci_authorized_at(
            client, repo, pr_number, author_login=author_login, author_association=author_association
        )
        is not None
    )


def find_project_ci_label_heads(client: GitHubClient, repo: str) -> set[str]:
    """The head commits of the open pull requests carrying `use project ci`."""
    return {
        node["headRefOid"]
        for node in _search(
            client,
            PROJECT_CI_HEADS_QUERY,
            f'repo:{repo} is:pr is:open label:"{LABEL_USE_PROJECT_CI}"',
        )
    }


def report_project_ci_passed(
    client: GitHubClient,
    *,
    repo: str,
    attention: list[tuple[int, str]],
    budget: int = MAX_PROJECT_CI_PASSED_PER_RUN,
) -> list[int]:
    """
    Keep the `CI passed` status of pull requests with `use project ci` in line with project CI.

    Released pull requests leave the reconciler's pass, but a `success` it posted from the fork run
    would still let them merge before project CI has passed. Return the numbers it wrote for.

    :param budget: the most `success` statuses to write; revoking one is never limited.
    :param attention: collects the pull requests whose status could not be read or written; the
        others are still handled.
    """
    written: list[int] = []
    successes = 0
    for node in _search(
        client,
        PROJECT_CI_PASSED_QUERY
        % {
            "context": CI_PASSED_CONTEXT,
            "cancelled": CI_PASSED_CANCELLED_JOB_NAME,
            "not_run": PROJECT_CI_NOT_RUN_JOB_NAME,
            "app_id": GITHUB_ACTIONS_APP_ID,
        },
        f'repo:{repo} is:pr is:open label:"{LABEL_USE_PROJECT_CI}" sort:updated-desc',
    ):
        try:
            if is_head_listed(node):
                status = (node["commits"]["nodes"][0]["commit"].get("status") or {}).get("context") or {}
                state, description = (status.get("state") or "").lower(), status.get("description")
                passed_url = find_project_ci_passed_url(node)
            else:
                rest_status = read_ci_passed_status(client, repo, node["headRefOid"])
                state, description = rest_status.get("state"), rest_status.get("description")
                passed_url = read_project_ci_passed_url(client, repo, node["headRefOid"])
            # Both the status and the project check run must pass when they share a name, so a
            # status the monitor never posted is not created here.
            if not state:
                continue
            if passed_url:
                # Whether the result is recent enough to merge on is decided by report_ci_up_to_date.
                if (state, description) == ("success", CI_PASSED_PROJECT_DESCRIPTION) or (
                    is_stale_ci_passed_description(description)
                ):
                    continue
                if successes >= budget:
                    console_print(
                        f"[info]`{CI_PASSED_CONTEXT}` of more pull requests left for the next run[/]"
                    )
                    continue
                change = ("success", passed_url, CI_PASSED_PROJECT_DESCRIPTION)
            elif state == "success" or (
                state == "failure" and description in CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTIONS
            ):
                change = (
                    "pending",
                    f"https://github.com/{repo}/pull/{node['number']}/checks",
                    CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
                )
            else:
                continue
            client.set_status(node["number"], node["headRefOid"], *change, context=CI_PASSED_CONTEXT)
            written.append(node["number"])
            successes += change[0] == "success"
        except Exception as e:
            console_print(f"[error]#{node['number']}: `{CI_PASSED_CONTEXT}` not updated: {e}[/]")
            attention.append((node["number"], f"`{CI_PASSED_CONTEXT}` not updated: {describe_error(e)}"))
    return written


# A maintainer labels a pull request with it when, once merged, it makes green CI runs of an older
# main wrong to merge on, for example by adding a static check that open pull requests may fail.
# The newest such pull request merged to main is the rebase floor. Labelling is limited to triage
# rights, so a contributor cannot move the floor.
LABEL_MUST_REBASE = "must rebase"
STALE_BEHIND_REASON = f"the tested main is {MAX_BEHIND_COMMITS} or more commits behind"
REBASE_FLOOR_QUERY = """
query($q: String!, $cursor: String, $first: Int = 100) {
  search(type: ISSUE, first: $first, after: $cursor, query: $q) {
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest { number mergedAt mergeCommit { oid } } }
  }
}
"""


def stale_floor_reason(number: int) -> str:
    return f"main has #{number}, which all pull requests must include"


# Rebase requests and their withdrawals the up-to-date pass writes per run; the next run continues.
MAX_UP_TO_DATE_PER_RUN = 10

# `checkName` in a `checkSuites` filter matches no Actions suite: only check runs are filtered by name.
UP_TO_DATE_QUERY = """
query($q: String!, $cursor: String, $first: Int = 50) {
  search(type: ISSUE, first: $first, after: $cursor, query: $q) {
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest {
      number headRefOid baseRefName
      commits(last: 1) { nodes { commit {
        oid
        status { context(name: "%(context)s") { state description } }
        checkSuites(first: 20, filterBy: {appId: %(app_id)d}) { nodes {
          createdAt
          workflowRun { url event workflow { resourcePath } }
          checkRuns(first: 10, filterBy: {checkName: "%(context)s"}) { nodes { conclusion } }
        } }
      } } }
    } }
  }
}
"""


@dataclass(frozen=True)
class RebaseCutoff:
    """
    The time a project CI run of a pull request to main must have started after to be up to date.

    A `pull_request` run tests the merge with the tip of main at its start, so a run started before
    a commit landed on main did not test that commit. Commits are dated by their committer date,
    which for a pull request merged on GitHub is the time it merged.
    """

    instant: str
    reason: str


def find_rebase_cutoff(client: GitHubClient, repo: str) -> RebaseCutoff | None:
    """
    The later of the time the commit ``MAX_BEHIND_COMMITS - 1`` behind main's tip landed and the
    time the rebase floor, the newest pull request labelled LABEL_MUST_REBASE, merged to main. None
    when main has neither.
    """
    # (time, is the floor, reason); on a tie the floor wins, as its reason says what to rebase onto.
    candidates: list[tuple[datetime, bool, str]] = [
        (_parse_time(commit["commit"]["committer"]["date"]), False, STALE_BEHIND_REASON)
        for commit in client.rest_get(f"repos/{repo}/commits?sha=main&per_page=1&page={MAX_BEHIND_COMMITS}")[
            :1
        ]
    ]
    candidates.extend(
        (_parse_time(node["mergedAt"]), True, stale_floor_reason(node["number"]))
        for node in _search(
            client,
            REBASE_FLOOR_QUERY,
            f'repo:{repo} is:pr is:merged base:main label:"{LABEL_MUST_REBASE}"',
        )
        if node.get("mergedAt")
    )
    latest = max(candidates, default=None)
    return RebaseCutoff(latest[0].isoformat(), latest[2]) if latest else None


class MainUnreadableError(Exception):
    """Main's newest commits or the rebase floor could not be read on this run."""


class StaleBaseFinder:
    """
    Judge the ``main`` commit a green fork run tested by the rules a project CI result is held to.

    The fork run's base is compared with ``main`` once, when the run turns green, so without this a
    green fork result kept `CI passed` however far ``main`` moved on, and past a rebase floor. Main is
    linear, so a commit fewer than ``MAX_BEHIND_COMMITS`` behind its tip is one of its newest
    ``MAX_BEHIND_COMMITS`` commits. Read on first use, once per reconciler run; ``error`` is set when
    that failed.
    """

    def __init__(self, client: GitHubClient, repo: str) -> None:
        self.client = client
        self.repo = repo
        self.error: Exception | None = None

    @functools.cached_property
    def _window(self) -> tuple[list[str], tuple[int, int] | None] | None:
        """Main's newest commits, tip first, and the index and number of the rebase floor among them."""
        try:
            recent = [
                commit["sha"]
                for page in range(1, -(-MAX_BEHIND_COMMITS // 100) + 1)
                for commit in self.client.rest_get(
                    f"repos/{self.repo}/commits?sha=main&per_page=100&page={page}"
                )
            ][:MAX_BEHIND_COMMITS]
            floors = [
                node
                for node in _search(
                    self.client,
                    REBASE_FLOOR_QUERY,
                    f'repo:{self.repo} is:pr is:merged base:main label:"{LABEL_MUST_REBASE}"',
                )
                if node.get("mergedAt") and (node.get("mergeCommit") or {}).get("oid")
            ]
        except (GitHubError, KeyError, TypeError) as e:
            console_print(f"[error]Could not read main to check the bases fork CI tested: {e}[/]")
            self.error = e
            return None
        newest = max(floors, key=lambda node: _parse_time(node["mergedAt"]), default=None)
        # A floor older than the window is covered by it.
        floor = (
            (recent.index(newest["mergeCommit"]["oid"]), newest["number"])
            if newest is not None and newest["mergeCommit"]["oid"] in recent
            else None
        )
        return recent, floor

    def find_reason(self, sha: str) -> str | None:
        """
        Why ``sha`` is too old to merge on, None when it is current.

        :raises MainUnreadableError: when ``main`` could not be read on this run.
        """
        if self._window is None:
            raise MainUnreadableError("main could not be read to check the base fork CI tested")
        recent, floor = self._window
        if sha not in recent:
            return STALE_BEHIND_REASON
        if floor is not None and recent.index(sha) > floor[0]:
            return stale_floor_reason(floor[1])
        return None


def _parse_time(instant: str) -> datetime:
    return datetime.fromisoformat(instant.replace("Z", "+00:00"))


@dataclass(frozen=True)
class PassedRun:
    """
    The latest project CI run of a head commit whose `CI passed` job succeeded.

    :param url: the run's URL.
    :param started: when the run was created.
    :param earliest_green: when the earliest run of the head commit whose `CI passed` job succeeded
        was created. Runs of pull requests to other branches sharing the head commit, open or not,
        are listed too, and cannot be told apart from those of the pull request to main.
    """

    url: str
    started: str
    earliest_green: str


def find_passed_run(node: dict[str, Any]) -> PassedRun | None:
    """
    The latest project CI `pull_request` run whose `CI passed` job ran on the listed head commit,
    when that job succeeded.

    Runs that report the job under another name, such as cancelled ones, are left out, so they do
    not hide an older result; a run still in progress does not either, until its job reports.
    """
    suites = [
        suite
        for suite in (node["commits"]["nodes"][0]["commit"].get("checkSuites") or {}).get("nodes") or []
        if (run := suite.get("workflowRun") or {}).get("event") == "pull_request"
        and _workflow_file((run.get("workflow") or {}).get("resourcePath")) in PROJECT_CI_WORKFLOW_FILES
        and suite["checkRuns"]["nodes"]
    ]
    green = [
        suite
        for suite in suites
        if any(check["conclusion"] == "SUCCESS" for check in suite["checkRuns"]["nodes"])
    ]
    latest = max(suites, key=lambda suite: _parse_time(suite["createdAt"]), default=None)
    if latest is None or latest not in green:
        return None
    earliest = min(green, key=lambda suite: _parse_time(suite["createdAt"]))
    return PassedRun(latest["workflowRun"]["url"], latest["createdAt"], earliest["createdAt"])


def read_passed_run(client: GitHubClient, repo: str, head_sha: str) -> PassedRun | None:
    """``find_passed_run`` for a head commit the search did not list, read from REST."""
    passed = {
        check["check_suite"]["id"]: check["conclusion"]
        for check in client.rest_get(
            f"repos/{repo}/commits/{head_sha}/check-runs?check_name={quote(CI_PASSED_CONTEXT)}"
            "&filter=latest&per_page=100"
        ).get("check_runs", [])
    }
    runs = [
        run
        for run in client.rest_get(
            f"repos/{repo}/actions/runs?event=pull_request&head_sha={head_sha}&per_page=100"
        ).get("workflow_runs", [])
        if _workflow_file(run.get("path")) in PROJECT_CI_WORKFLOW_FILES and run["check_suite_id"] in passed
    ]
    green = [run for run in runs if passed[run["check_suite_id"]] == "success"]
    latest = max(runs, key=lambda run: _parse_time(run["created_at"]), default=None)
    if latest is None or latest not in green:
        return None
    earliest = min(green, key=lambda run: _parse_time(run["created_at"]))
    return PassedRun(latest["html_url"], latest["created_at"], earliest["created_at"])


@dataclass
class HeadCommit:
    """The open pull requests sharing one head commit, and that commit's result and status."""

    numbers: list[int]
    bases: set[str]
    passed: PassedRun | None
    state: str
    description: str | None


def decide_up_to_date_status(head: HeadCommit, cutoff: RebaseCutoff | None) -> tuple[str, str, str] | None:
    """
    The `CI passed` status to write on a head commit, None to leave it.

    A commit status belongs to the commit, so all pull requests sharing it get one decision: a
    rebase request while one of them targets main with a stale result. The result is judged by the
    earliest green run of the head commit: a newer one may belong to a pull request to another
    branch sharing the commit, even one since closed, and the runs do not say which base they
    tested. Asking for a rebase is the safe side; a push gets a new head commit, which starts over.
    """
    if head.passed is None:
        return None
    started = head.passed.earliest_green
    if cutoff is not None and "main" in head.bases and _parse_time(started) < _parse_time(cutoff.instant):
        change = ("failure", CI_PASSED_STALE_DOCS_URL, stale_ci_passed_description(cutoff.reason))
    elif is_stale_ci_passed_description(head.description):
        change = ("success", head.passed.url, CI_PASSED_PROJECT_DESCRIPTION)
    else:
        return None
    return None if (head.state, head.description) == (change[0], change[2]) else change


def report_ci_up_to_date(
    client: GitHubClient,
    *,
    repo: str,
    attention: list[tuple[int, str]],
    cutoff: RebaseCutoff | None,
    budget: int = MAX_UP_TO_DATE_PER_RUN,
) -> list[int]:
    """
    Block the merge of pull requests to main whose green project CI tested too old a main.

    CI tests a pull request merged with the base branch as it was when the run started, and a re-run
    tests the same merge. A pull request whose last run is old can therefore merge on a result main
    has since invalidated, for example by adding a static check the pull request fails. Every open
    pull request that is not a draft is checked, not only approved ones, so that the status is there
    before an approval lets auto-merge go ahead. The `CI passed` status written here fails while
    the result is stale, and becomes the project CI success once no pull request to main has the
    head commit, or the cutoff moves back before its earliest green run. Return the pull requests written for.
    """
    heads: dict[str, HeadCommit] = {}
    # A head commit whose status could not be read is left alone, for all pull requests sharing it.
    unread: set[str] = set()
    for node in _search(
        client,
        UP_TO_DATE_QUERY % {"context": CI_PASSED_CONTEXT, "app_id": GITHUB_ACTIONS_APP_ID},
        f'repo:{repo} is:pr is:open -is:draft -label:"{LABEL_FORK_CI_REQUIRED}" sort:updated-desc',
    ):
        sha = node["headRefOid"]
        if sha in unread:
            continue
        if sha in heads:
            heads[sha].numbers.append(node["number"])
            heads[sha].bases.add(node.get("baseRefName") or "")
            continue
        try:
            if is_head_listed(node):
                passed = find_passed_run(node)
                status = (node["commits"]["nodes"][0]["commit"].get("status") or {}).get("context") or {}
                state, description = (status.get("state") or "").lower(), status.get("description")
            else:
                passed = read_passed_run(client, repo, sha)
                rest_status = read_ci_passed_status(client, repo, sha)
                state, description = rest_status.get("state", ""), rest_status.get("description")
        except Exception as e:
            console_print(f"[error]#{node['number']}: up-to-date `{CI_PASSED_CONTEXT}` not read: {e}[/]")
            attention.append(
                (node["number"], f"up-to-date `{CI_PASSED_CONTEXT}` not read: {describe_error(e)}")
            )
            unread.add(sha)
            continue
        heads[sha] = HeadCommit([node["number"]], {node.get("baseRefName") or ""}, passed, state, description)

    written: list[int] = []
    for sha, head in heads.items():
        change = decide_up_to_date_status(head, cutoff)
        if change is None:
            continue
        if len(written) >= budget:
            console_print(
                f"[info]Up-to-date `{CI_PASSED_CONTEXT}` of more pull requests left for the next run[/]"
            )
            break
        number = head.numbers[0]
        try:
            client.set_status(number, sha, *change, context=CI_PASSED_CONTEXT)
            written.append(number)
        except Exception as e:
            console_print(f"[error]#{number}: up-to-date `{CI_PASSED_CONTEXT}` not updated: {e}[/]")
            attention.append((number, f"up-to-date `{CI_PASSED_CONTEXT}` not updated: {describe_error(e)}"))
    return written


# GitHub ends a GraphQL search that takes it too long in HTTP 504 on every attempt, while smaller pages
# of the same search succeed. Once a page keeps failing with server errors, it is asked for again in
# these sizes in turn, and the rest of the search keeps the smaller size.
SEARCH_FALLBACK_PAGE_SIZES = (25, 10)


def _search(client: GitHubClient, query: str, search_query: str) -> Iterable[dict[str, Any]]:
    cursor = None
    fallback_page_sizes = iter(SEARCH_FALLBACK_PAGE_SIZES)
    page_size: int | None = None
    while True:
        variables: dict[str, Any] = {"q": search_query, "cursor": cursor}
        if page_size is not None:
            variables["first"] = page_size
        try:
            result = client.graphql(query, variables)["search"]
        except GitHubError as e:
            page_size = next(fallback_page_sizes, None) if SERVER_ERROR.search(str(e)) else None
            if page_size is None:
                raise
            console_print(f"[warning]Search {search_query!r} keeps failing, trying {page_size} per page[/]")
            continue
        yield from (node for node in result["nodes"] if node)
        if not result["pageInfo"]["hasNextPage"]:
            return
        cursor = result["pageInfo"]["endCursor"]


def fetch_open_pull_requests(
    client: GitHubClient, numbers: Sequence[int], *, repo: str
) -> list[dict[str, Any]]:
    """
    Return the pass 2 nodes of the pull requests among these that are still open, each once.

    Reads them by number rather than through the search index, which can take minutes to list a
    pull request under a label added moments before.
    """
    owner, name = repo.split("/", 1)
    numbers = list(dict.fromkeys(numbers))
    nodes: list[dict[str, Any]] = []
    for start in range(0, len(numbers), PASS_TWO_PAGE_SIZE):
        batch = numbers[start : start + PASS_TWO_PAGE_SIZE]
        pull_requests = " ".join(
            f"pr{index}: pullRequest(number: {number}) {{ state ...PassTwoFields }}"
            for index, number in enumerate(batch)
        )
        result = (
            client.graphql(
                PULL_REQUESTS_BY_NUMBER_QUERY % {"pull_requests": pull_requests, **PASS_TWO_CONTEXTS},
                {"owner": owner, "name": name},
                allow_partial=True,
            )["repository"]
            or {}
        )
        nodes.extend(node for node in result.values() if node and node["state"] == "OPEN")
    return nodes


HEAD_COMMIT_QUERY = """
query($q: String!, $cursor: String, $first: Int = 100) {
  search(type: ISSUE, first: $first, after: $cursor, query: $q) {
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest { number headRefOid } }
  }
}
"""


def find_pull_requests_with_head(client: GitHubClient, repo: str, head_sha: str) -> list[int]:
    """
    The open pull requests whose head commit is this one, whatever their head branch.

    A search for the commit lists the pull requests that contain it, those from forks included, which
    GitHub's listings of a commit's pull requests leave out.
    """
    return [
        node["number"]
        for node in _search(client, HEAD_COMMIT_QUERY, f"repo:{repo} is:pr is:open {head_sha}")
        if node["headRefOid"] == head_sha
    ]


def _is_not_found(error: GitHubError) -> bool:
    return "404" in str(error) or "Not Found" in str(error)


def read_file(client: GitHubClient, repo: str, path: str, ref: str) -> str | None:
    """Return a file's content at a ref, or None when it does not exist there."""
    try:
        content = client.rest_get(f"repos/{repo}/contents/{path}?ref={quote(ref, safe='')}")
    except GitHubError as e:
        if _is_not_found(e):
            return None
        raise
    return base64.b64decode(content["content"]).decode()


class BaseGateConfigs:
    """
    The gate configuration of each base branch, as the gate job of a pull request against it reads it.

    The default branch's configuration comes from the reconciler's own checkout; any other base
    branch's is read from GitHub once per run.
    """

    def __init__(self, client: GitHubClient, *, repo: str, default_branch: str, default_config: GateConfig):
        self._client = client
        self._repo = repo
        self._configs: dict[str, GateConfig | None] = {default_branch: default_config}

    def _read(self, path: str, base_ref: str) -> str | None:
        return read_file(self._client, self._repo, path, base_ref)

    def get(self, base_ref: str) -> GateConfig | None:
        """Return the base branch's configuration, or None when the base branch has no gate."""
        if base_ref not in self._configs:
            config_text = self._read(GATE_CONFIG_PATH, base_ref)
            has_script = self._read(GATE_SCRIPT_PATH, base_ref) is not None
            if config_text is None and not has_script:
                self._configs[base_ref] = None
            elif config_text is None or not has_script:
                # The gate job fails for these pull requests instead of deciding; so does this.
                raise ValueError(
                    f"base branch {base_ref} has only one of {GATE_CONFIG_PATH} and {GATE_SCRIPT_PATH}"
                )
            else:
                self._configs[base_ref] = parse_config(config_text)
        return self._configs[base_ref]


def find_ci_run_since(
    client: GitHubClient, repo: str, *, head_repo: str, head_ref: str, head_sha: str, since: datetime
) -> datetime | None:
    """
    When the latest ci-amd.yml pull_request run of a branch's commit created at or after ``since`` was created.

    The gate decides with the creation time of its own run (GateEvent.ci_run_at); this reads the
    same time back, so both decide alike for a pilot's pull request created before they joined.
    Runs are matched by branch and fork too: the same commit pushed to another branch is another
    pull request's.
    """
    created = quote(f">={since.astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')}", safe="")
    runs = client.rest_get(
        f"repos/{repo}/actions/workflows/{CI_WORKFLOW_FILE}/runs?event=pull_request"
        f"&branch={quote(head_ref, safe='')}&head_sha={head_sha}&created={created}&per_page=100"
    ).get("workflow_runs", [])
    times = [
        parse_github_datetime(run["created_at"])
        for run in runs
        if ((run.get("head_repository") or {}).get("full_name") or "").casefold() == head_repo.casefold()
    ]
    return max((time for time in times if time is not None), default=None)


def read_ci_run_at(
    client: GitHubClient,
    repo: str,
    config: GateConfig,
    *,
    author: str,
    created_at: datetime | None,
    head_repo: str,
    head_ref: str,
    head_sha: str,
) -> datetime | None:
    """The ``ci_run_at`` of a gate event; only read for a pilot's pull request created before they joined."""
    joined_at = config.find_pilot_join_after(author, created_at)
    if joined_at is None or not (head_repo and head_ref and head_sha):
        return None
    return find_ci_run_since(
        client, repo, head_repo=head_repo, head_ref=head_ref, head_sha=head_sha, since=joined_at
    )


def mark_older_pilot_pull_request(
    pr: PullRequestSnapshot, config: GateConfig, *, repo: str, now: datetime
) -> PullRequestSnapshot:
    """
    Record that a pilot's pull request created before they joined is gated, for the tampering check.

    Its `fork ci required` label shows that discovery found a run created after joining, which is
    what gated it; that run is not read again, because the reconciler deletes gated runs. Before the
    join instant the label came from something else, such as `use fork ci`. Its runs from before
    joining are left out of the tampering check only when project CI was allowed then.
    """
    joined_at = config.find_pilot_join_after(pr.author_login, pr.created_at)
    if joined_at is None or joined_at > now:
        return pr
    allowed_before = decide(_gate_event(pr, repo), config).reason not in GATED_REASONS
    return replace(pr, ci_run_at=joined_at, pilot_joined_at=joined_at if allowed_before else None)


def search_discovery_candidates(
    client: GitHubClient, *, repo: str, now: datetime
) -> Iterator[dict[str, Any]]:
    """The open pull requests without `fork ci required` that changed lately or carry `use fork ci`."""
    since = (now - DISCOVERY_WINDOW).strftime("%Y-%m-%dT%H:%M:%SZ")
    for search_query in (
        f'repo:{repo} is:pr is:open updated:>={since} -label:"{LABEL_FORK_CI_REQUIRED}"',
        f'repo:{repo} is:pr is:open label:"{LABEL_USE_FORK_CI}" -label:"{LABEL_FORK_CI_REQUIRED}"',
    ):
        yield from _search(
            client,
            DISCOVERY_QUERY % {"context": CI_PASSED_CONTEXT, "fork_status": STATUS_CONTEXT},
            search_query,
        )


# The search index lists a pull request some minutes after it is opened or pushed to, while the pull
# request list has it at once. A push lands near the top of the list sorted by update.
UNINDEXED_PULL_REQUESTS_READ = 30


def find_unindexed_pull_requests(
    client: GitHubClient, repo: str, *, since: datetime, listed: set[int]
) -> list[int]:
    """The open pull requests without `fork ci required` updated since then that the search did not list."""
    pulls = client.rest_get(
        f"repos/{repo}/pulls?state=open&sort=updated&direction=desc&per_page={UNINDEXED_PULL_REQUESTS_READ}"
    )
    return [
        pull["number"]
        for pull in pulls
        if pull["number"] not in listed
        and (updated := parse_github_datetime(pull["updated_at"])) is not None
        and updated >= since
        and LABEL_FORK_CI_REQUIRED not in {label["name"] for label in pull["labels"]}
    ]


def convert_to_discovery_node(node: dict[str, Any]) -> dict[str, Any]:
    """
    Give a pull request read with ``PassTwoFields`` the commit status names ``DISCOVERY_QUERY`` uses.

    There ``context`` is `CI passed` and ``forkStatus`` the fork CI status, which ``discover`` reads
    to recognise a release to project CI.
    """
    commits = []
    for commit_node in (node.get("commits") or {}).get("nodes") or []:
        commit = commit_node.get("commit") or {}
        status = commit.get("status") or {}
        commits.append(
            {
                "commit": {
                    **commit,
                    "status": {"context": status.get("ciPassed"), "forkStatus": status.get("context")},
                }
            }
        )
    return {**node, "commits": {"nodes": commits}}


class Discovery(NamedTuple):
    labelled: list[int]
    ungated: list[dict[str, Any]]


def discover(
    client: GitHubClient,
    configs: BaseGateConfigs,
    nodes: Iterable[dict[str, Any]],
    *,
    repo: str,
    unknown: list[tuple[int, str]],
) -> Discovery:
    """
    Label the newly gated pull requests among these with `fork ci required`.

    :param nodes: pull requests without the label, with the fields ``DISCOVERY_QUERY`` reads.
    :param unknown: collects the pull requests whose base branch configuration could not be read.
    """
    seen: set[int] = set()
    discovery = Discovery(labelled=[], ungated=[])
    for node in nodes:
        if node["number"] in seen:
            continue
        seen.add(node["number"])
        try:
            config = configs.get(node["baseRefName"])
        except (GitHubError, ValueError) as e:
            unknown.append((node["number"], f"{type(e).__name__}: {e}"))
            continue
        if config is None:
            discovery.ungated.append(node)
            continue
        author = _login(node.get("author"))
        created_at = parse_github_datetime(node["createdAt"])
        event = GateEvent(
            event_name="pull_request",
            repository=repo,
            ref="",
            head_repository=(node.get("headRepository") or {}).get("nameWithOwner") or "",
            author_login=author,
            author_association=node["authorAssociation"],
            created_at=created_at,
            labels=_labels(node),
            ci_run_at=read_ci_run_at(
                client,
                repo,
                config,
                author=author,
                created_at=created_at,
                head_repo=(node.get("headRepository") or {}).get("nameWithOwner") or "",
                head_ref=node.get("headRefName") or "",
                head_sha=node.get("headRefOid") or "",
            ),
        )
        without_project_ci = replace(
            event, labels=tuple(label for label in event.labels if label != LABEL_USE_PROJECT_CI)
        )
        if (
            LABEL_USE_PROJECT_CI in event.labels
            and decide(without_project_ci, config).reason in GATED_REASONS
        ):
            # Avoid rediscovering a released pull request.
            commit = ((node.get("commits") or {}).get("nodes") or [{}])[0].get("commit") or {}
            statuses = commit.get("status") or {}
            status = statuses.get("forkStatus", statuses.get("context")) or {}
            checks_url = f"https://github.com/{repo}/pull/{node['number']}/checks"
            released_at = parse_github_datetime(status["createdAt"]) if status.get("createdAt") else None
            timeline = node.get("timelineItems")
            release_is_current = (
                released_at is not None
                and isinstance(timeline, dict)
                and isinstance(timeline.get("nodes"), list)
                and not timeline.get("pageInfo", {}).get("hasPreviousPage", True)
            )
            for item in (timeline or {}).get("nodes") or []:
                kind = item.get("__typename")
                if kind not in ("BaseRefChangedEvent", "ReopenedEvent", "UnlabeledEvent"):
                    continue
                if kind == "UnlabeledEvent" and (item.get("label") or {}).get("name") != LABEL_USE_PROJECT_CI:
                    continue
                changed_at = parse_github_datetime(item["createdAt"]) if item.get("createdAt") else None
                if changed_at is None or released_at is None or changed_at >= released_at:
                    release_is_current = False
                    break
            if (
                release_is_current
                and commit.get("oid") == node["headRefOid"]
                and status.get("targetUrl") == checks_url
                and status_state(
                    (
                        (status.get("state") or "").lower(),
                        checks_url,
                        status.get("description") or "",
                    )
                )
                == ForkState.RELEASED.value
            ):
                discovery.ungated.append(node)
                continue

            try:
                authorized = is_project_ci_rerun_authorized(
                    client,
                    repo,
                    node["number"],
                    author_login=author,
                    author_association=node["authorAssociation"],
                )
            except GitHubError as e:
                unknown.append((node["number"], describe_error(e)))
                continue

            if not authorized:
                client.remove_label(node["number"], LABEL_USE_PROJECT_CI)
                client.create_comment(
                    node["number"],
                    unauthorized_project_ci_label_comment(),
                )
                node["labels"]["nodes"] = [
                    label for label in node["labels"]["nodes"] if label["name"] != LABEL_USE_PROJECT_CI
                ]
                event = replace(event, labels=_labels(node))
            else:
                client.add_labels(node["number"], [LABEL_FORK_CI_REQUIRED])
                discovery.labelled.append(node["number"])
                continue

        if decide(event, config).reason in GATED_REASONS:
            client.add_labels(node["number"], [LABEL_FORK_CI_REQUIRED])
            discovery.labelled.append(node["number"])
        else:
            discovery.ungated.append(node)
    return discovery


class SearchDiscovery(NamedTuple):
    labelled: list[int]
    ci_passed_written: list[int]


def discover_by_search(
    client: GitHubClient,
    configs: BaseGateConfigs,
    *,
    repo: str,
    now: datetime,
    unknown: list[tuple[int, str]],
) -> SearchDiscovery:
    """
    Label the newly gated pull requests the discovery search lists, and recover the others' `CI passed`.

    Return the numbers labelled, and those whose `CI passed` got project CI's `success`, see
    ``report_orphaned_ci_passed``.
    """
    candidates = list(search_discovery_candidates(client, repo=repo, now=now))
    try:
        unindexed = find_unindexed_pull_requests(
            client, repo, since=now - DISCOVERY_WINDOW, listed={node["number"] for node in candidates}
        )
        candidates.extend(
            convert_to_discovery_node(node)
            for node in fetch_open_pull_requests(client, unindexed, repo=repo)
            if LABEL_FORK_CI_REQUIRED not in _labels(node)
        )
    except GitHubError as e:
        console_print(
            f"[warning]Pull requests the search does not list yet are left for the next run: {e}[/]"
        )
    discovery = discover(client, configs, candidates, repo=repo, unknown=unknown)
    ci_passed_written: list[int] = []
    for node in discovery.ungated:
        if LABEL_USE_PROJECT_CI in _labels(node):
            continue
        try:
            report_orphaned_ci_passed(client, repo, node, ci_passed_written)
        except Exception as e:
            console_print(f"[error]#{node['number']}: `{CI_PASSED_CONTEXT}` not updated: {e}[/]")
            unknown.append((node["number"], f"`{CI_PASSED_CONTEXT}` not updated: {describe_error(e)}"))
    return SearchDiscovery(labelled=discovery.labelled, ci_passed_written=ci_passed_written)


def read_ci_passed_status(client: GitHubClient, repo: str, head_sha: str) -> dict[str, Any]:
    """The ``CI passed`` commit status of a head commit that the search did not list, from REST."""
    statuses = client.rest_get(
        f"repos/{repo}/commits/{head_sha}/status?per_page=100", paginate=True, items_key="statuses"
    )
    return next((status for status in statuses if status["context"] == CI_PASSED_CONTEXT), {})


def report_orphaned_ci_passed(
    client: GitHubClient, repo: str, node: dict[str, Any], written: list[int]
) -> None:
    """
    Post the project CI `success` for a pull request that is not gated but has a stale `CI passed` status.

    A pull request that left the gated flow, for example by losing `use project ci` or `use fork ci`
    while the gate is off, keeps the `pending` or fork status the reconciler wrote, and a status and
    a check run of one name must both pass. Only a status the reconciler wrote counts, and only
    discovery's 24 hour window sees the pull request.
    """
    commit = ((node.get("commits") or {}).get("nodes") or [{}])[0].get("commit") or {}
    if commit.get("oid") == node["headRefOid"]:
        status = (commit.get("status") or {}).get("context") or {}
    else:
        status = read_ci_passed_status(client, repo, node["headRefOid"])
    if (
        (status.get("state") or "").lower() in ("", "success")
        or not is_fork_ci_passed_description(status.get("description"))
        or len(written) >= MAX_PROJECT_CI_PASSED_PER_RUN
    ):
        return
    if passed_url := read_project_ci_passed_url(client, repo, node["headRefOid"]):
        client.set_status(
            node["number"],
            node["headRefOid"],
            "success",
            passed_url,
            CI_PASSED_PROJECT_DESCRIPTION,
            context=CI_PASSED_CONTEXT,
        )
        written.append(node["number"])


def fetch_fork_observations(
    client: GitHubClient, prs: list[PullRequestSnapshot]
) -> dict[int, ForkObservation]:
    observations: dict[int, ForkObservation] = {}
    with_fork = [pr for pr in prs if pr.head_repo]
    for start in range(0, len(with_fork), FORK_BATCH_SIZE):
        batch = with_fork[start : start + FORK_BATCH_SIZE]
        declarations, fields, variables = [], [], {}
        for index, pr in enumerate(batch):
            owner, name = pr.head_repo.split("/", 1)  # type: ignore[union-attr]
            declarations.append(f"$o{index}: String!, $n{index}: String!, $s{index}: GitObjectID!")
            fields.append(
                f"pr{index}: repository(owner: $o{index}, name: $n{index}) {{ object(oid: $s{index}) {{ "
                "... on Commit { checkSuites(first: 30) { nodes { createdAt updatedAt status conclusion "
                "workflowRun { databaseId runAttempt url event workflow { resourcePath } } } } } } }"
            )
            variables.update({f"o{index}": owner, f"n{index}": name, f"s{index}": pr.head_sha})
        query = f"query({', '.join(declarations)}) {{ {' '.join(fields)} }}"
        data = client.graphql(query, variables, allow_partial=True)
        for index, pr in enumerate(batch):
            repository = data.get(f"pr{index}")
            if repository is None:
                observations[pr.number] = ForkObservation(error=f"fork {pr.head_repo} is not readable")
                continue
            commit = repository.get("object") or {}
            # Only a push run executes the workflow from the head commit itself. A pull_request
            # run inside the fork (into the fork's own main) runs a merge the contributor controls
            # and could be made to pass trivially.
            suites = [
                suite
                for suite in (commit.get("checkSuites") or {}).get("nodes") or []
                if (run := suite.get("workflowRun") or {}).get("event") in ("push", "workflow_dispatch")
                and _workflow_file((run.get("workflow") or {}).get("resourcePath")) == CI_WORKFLOW_FILE
            ]
            if not suites:
                observations[pr.number] = ForkObservation()
                continue
            latest = max(
                suites,
                key=lambda suite: (
                    suite["createdAt"],
                    (suite.get("workflowRun") or {}).get("runAttempt") or 1,
                ),
            )
            observations[pr.number] = ForkObservation(
                suite_status=latest["status"],
                suite_conclusion=latest["conclusion"],
                run_url=latest["workflowRun"]["url"],
                run_id=latest["workflowRun"].get("databaseId"),
                run_attempt=latest["workflowRun"].get("runAttempt"),
                completed_at=(
                    parse_github_datetime(latest.get("updatedAt") or "")
                    if latest["status"] == "COMPLETED"
                    else None
                ),
            )
    return observations


def wait_for_fork_run(client: GitHubClient, pr: PullRequestSnapshot) -> ForkObservation | None:
    """Read the fork's runs of the head commit again until one is listed; None if none is in time."""
    for _ in range(FORK_RUN_WAIT // FORK_RUN_READ_INTERVAL):
        time.sleep(FORK_RUN_READ_INTERVAL.total_seconds())
        fork = fetch_fork_observations(client, [pr])[pr.number]
        if fork.suite_status is not None or fork.error is not None:
            return fork
    return None


def observe_for_targeted_run(
    client: GitHubClient, pr: PullRequestSnapshot, fork: ForkObservation
) -> ForkObservation | None:
    """
    What a targeted run acts on for a pull request; None when it leaves it to the scheduled runs.

    A targeted run can read the fork before the fork lists its run of the push, which would look like
    a fork waiting for a push, so it waits for the run. It leaves a green run alone: whether the run
    may count for `CI passed` depends on whether a pull request with `use project ci` has the same
    head commit, which only a scheduled run lists.
    """
    if observe_fork_state(fork, pr.marker)[0] == ForkState.AWAITING_PUSH:
        waited = wait_for_fork_run(client, pr)
        if waited is None:
            console_print(f"[info]#{pr.number}: the fork lists no run of the head commit; left for later[/]")
            return None
        fork = waited
    if observe_fork_state(fork, pr.marker)[0] == ForkState.GREEN:
        console_print(f"[info]#{pr.number}: the fork run is green; left for later[/]")
        return None
    return fork


def count_jobs(jobs: Iterable[dict[str, Any]]) -> JobCounts:
    """The finished jobs of a fork run that passed and that were cancelled, of those job statuses cover."""
    conclusions = [
        job.get("conclusion")
        for job in jobs
        if job["name"] not in UNREPORTED_JOB_NAMES and job.get("status") not in RUNNING_JOB_STATUSES
    ]
    return JobCounts(conclusions.count("success"), conclusions.count("cancelled"))


def find_job_counts(
    fork: ForkObservation, read_jobs: ReadJobs, jobs_reported: str | None
) -> JobCounts | None:
    """
    The job counts of the fork run, from its jobs when this reconciler run read them, or else from
    the key of the completed run whose jobs are all reported.
    """
    if fork.run_id is None:
        return None
    jobs = read_jobs.get(fork.run_id)
    if jobs is not None:
        return count_jobs(jobs)
    return parse_job_counts(jobs_reported)


def parse_job_counts(jobs_reported: str | None) -> JobCounts | None:
    """The job counts in a completed run's key, ``<run id>:<attempt>:<conclusion>:<passed>:<cancelled>``."""
    parts = (jobs_reported or "").split(":")
    if len(parts) != 5 or not (parts[3].isdigit() and parts[4].isdigit()):
        return None
    return JobCounts(int(parts[3]), int(parts[4]))


def build_job_statuses(jobs: Iterable[dict[str, Any]]) -> dict[str, tuple[str, str, str]]:
    """The ``(state, target URL, description)`` to report for each finished fork job, by context."""
    statuses: dict[str, tuple[str, str, str]] = {}
    # GitHub compares contexts case-insensitively, so differently capitalised names are one context.
    contexts: dict[str, str] = {}
    for job in jobs:
        if job["name"] in UNREPORTED_JOB_NAMES:
            continue
        outcome = "" if job.get("status") in RUNNING_JOB_STATUSES else job.get("conclusion") or ""
        if outcome not in JOB_STATUSES or outcome == "cancelled":
            # Unfinished and cancelled jobs are left to `Fork CI / Tests (AMD)`, which counts the
            # cancelled ones: a cancelled run cancels dozens at once. Skipped and neutral ones did no
            # work worth a check on the pull request.
            continue
        state, description = JOB_STATUSES[outcome]
        context = contexts.setdefault(
            job_status_context(job["name"]).casefold(), job_status_context(job["name"])
        )
        # Jobs can share a name, or two names can be the same once shortened; the worst one counts.
        reported = statuses.get(context)
        if reported is None or JOB_STATE_RANKS[state] < JOB_STATE_RANKS[reported[0]]:
            statuses[context] = (state, job["html_url"], description)
    return statuses


def find_failed_jobs(jobs: Iterable[dict[str, Any]]) -> list[FailedJob]:
    """The finished jobs of a fork run that did not pass, by name, leaving out the jobs every run has."""
    failed: dict[str, FailedJob] = {}
    for job in jobs:
        if job["name"] in UNREPORTED_JOB_NAMES or job.get("status") in RUNNING_JOB_STATUSES:
            continue
        conclusion = job.get("conclusion") or ""
        if JOB_STATUSES.get(conclusion, ("",))[0] != "failure":
            continue
        listed = failed.get(job["name"])
        # Of jobs sharing a name, one that failed is listed rather than one cancelled or timed out.
        if listed is None or (listed.conclusion != "failure" and conclusion == "failure"):
            failed[job["name"]] = FailedJob(job["name"], job["html_url"], conclusion)
    # Failures first: the cap on the listed jobs must not hide them behind cancelled or timed-out ones.
    return sorted(failed.values(), key=lambda job: (job.conclusion != "failure", job.name))


# The jobs of fork runs read in this reconciler run, by run id. None records a read that failed after
# its retries, so the next reader gives up at once instead of repeating them; the next run reads again.
ReadJobs = dict[int, list[dict[str, Any]] | None]


def read_run_jobs(
    client: GitHubClient,
    pr: PullRequestSnapshot,
    fork: ForkObservation,
    read_jobs: ReadJobs,
) -> list[dict[str, Any]] | None:
    """
    The jobs of the pull request's fork run; None when they cannot be read.

    :param read_jobs: the jobs already read in this reconciler run; a read made here is recorded too.
    """
    if fork.run_id is None or not pr.head_repo:
        return None
    if fork.run_id not in read_jobs:
        try:
            read_jobs[fork.run_id] = client.get_run_jobs(pr.head_repo, fork.run_id)
        except GitHubError as e:
            console_print(f"[warning]#{pr.number}: could not read the jobs of {fork.run_url}: {e}[/]")
            read_jobs[fork.run_id] = None
    return read_jobs[fork.run_id]


def read_failed_jobs(
    client: GitHubClient,
    pr: PullRequestSnapshot,
    fork: ForkObservation,
    read_jobs: ReadJobs,
) -> list[FailedJob] | None:
    """``find_failed_jobs`` of the pull request's fork run; None when its jobs cannot be read."""
    if fork.run_id is None or not pr.head_repo:
        return []
    jobs = read_run_jobs(client, pr, fork, read_jobs)
    return None if jobs is None else find_failed_jobs(jobs)


class ForkRunMerge(NamedTuple):
    """The base branch commit a fork run merged the head commit with, as its build-info job names it."""

    base_ref: str
    base_sha: str
    merge_base: str


def find_tested_merge(jobs: Iterable[dict[str, Any]]) -> ForkRunMerge | None:
    """The merge a fork run tested, from the name of a step of its `Build info` job; None if it named none."""
    for job in jobs:
        if job.get("name") != BUILD_INFO_JOB_NAME:
            continue
        for step in job.get("steps") or []:
            match = TESTED_MERGE_STEP.match(step.get("name") or "")
            if match and step.get("conclusion") == "success":
                return ForkRunMerge(match["base_ref"], match["base_sha"], match["merge_base"])
    return None


def read_tested_merge(
    client: GitHubClient,
    pr: PullRequestSnapshot,
    fork: ForkObservation,
    read_jobs: ReadJobs,
) -> ForkRunMerge | None:
    """
    ``find_tested_merge`` of the pull request's fork run.

    :raises GitHubError: when its jobs cannot be read, which says nothing about whether it merged.
    """
    jobs = read_run_jobs(client, pr, fork, read_jobs)
    if jobs is None:
        raise GitHubError(f"could not read the jobs of {fork.run_url}")
    return find_tested_merge(jobs)


class JobStatusReporter:
    """Reports each job of a pull request's fork run as a commit status, within a per-run budget."""

    def __init__(
        self,
        client: GitHubClient,
        *,
        repo: str,
        budget: int = compute_job_status_budget(None),
        alert_delays_as_of: datetime | None = None,
        read_jobs: ReadJobs | None = None,
    ):
        """
        :param alert_delays_as_of: when given, deferring the statuses of a run that finished long
            before it is reported.
        :param read_jobs: where the jobs read, or a failed read, are kept, for the state comment to reuse.
        """
        self._client = client
        self._repo = repo
        self._alert_delays_as_of = alert_delays_as_of
        self.remaining = budget
        self.read_jobs = {} if read_jobs is None else read_jobs
        self.deferred: list[int] = []
        # (pull request, attention item) for runs whose statuses are deferred long after they finished.
        self.delayed: list[tuple[int, str]] = []

    def _defer(self, pr: PullRequestSnapshot, fork: ForkObservation) -> None:
        self.deferred.append(pr.number)
        if (
            self._alert_delays_as_of is not None
            and fork.completed_at is not None
            and self._alert_delays_as_of - fork.completed_at >= MIRROR_DELAY_BEFORE_ALERT
        ):
            # Fixed text per run, so it is posted to Slack once while the delay lasts.
            self.delayed.append(
                (
                    pr.number,
                    f"job statuses of fork run {fork.run_url} are still not all posted more than "
                    f"{MIRROR_DELAY_BEFORE_ALERT} after it finished",
                )
            )

    def report(self, pr: PullRequestSnapshot, fork: ForkObservation) -> str | None:
        """
        Post the job statuses that changed; return the completed run's key once all are reported.

        The key is recorded in the marker, so a completed run's jobs are read once. A run in
        progress, or one whose statuses did not all fit in the budget, is read again next time. The
        key holds the run attempt, so a re-run in the fork is read again even when it ends with the
        same conclusion, and the run's passed jobs, which later runs show without reading the jobs.
        """
        if fork.run_id is None or not pr.head_repo:
            return None
        key = (
            f"{fork.run_id}:{fork.run_attempt}:{fork.suite_conclusion}"
            if fork.suite_status == "COMPLETED"
            else None
        )
        recorded = pr.marker.jobs if pr.marker is not None and pr.marker.sha == pr.head_sha else None
        # Recorded before the job counts were, a key has none; its jobs are then read once more.
        if (
            key is not None
            and recorded is not None
            and recorded.startswith(f"{key}:")
            and parse_job_counts(recorded) is not None
        ):
            return recorded
        # Without writes left, the reads are spent for nothing: a backlog of hundreds of pull requests
        # would otherwise cost two reads each on every run.
        if self.remaining == 0:
            self._defer(pr, fork)
            return None
        try:
            jobs = self._client.get_run_jobs(pr.head_repo, fork.run_id)
        except Exception:
            self.read_jobs[fork.run_id] = None
            raise
        self.read_jobs[fork.run_id] = jobs
        # By the case-folded context, as GitHub compares them.
        current = {
            status["context"].casefold(): (
                status["context"],
                (status["state"], status.get("target_url") or "", status.get("description") or ""),
            )
            for status in self._client.rest_get(
                f"repos/{self._repo}/commits/{pr.head_sha}/status?per_page=100",
                paginate=True,
                items_key="statuses",
            )
        }
        desired = build_job_statuses(jobs)
        counts = count_jobs(jobs)
        cancelled_state, cancelled_description = cancelled_jobs_status(counts.cancelled)
        desired[CANCELLED_JOBS_CONTEXT] = (cancelled_state, fork.run_url or "", cancelled_description)
        if key is not None:
            # Jobs of an earlier run of this commit that the completed run did not run, or skipped. A
            # cancelled job keeps what an earlier run reported for it.
            wanted = {context.casefold() for context in desired} | {
                job_status_context(job["name"]).casefold()
                for job in jobs
                if job.get("conclusion") == "cancelled" and job.get("status") not in RUNNING_JOB_STATUSES
            }
            for folded, (context, (_, target_url, _)) in current.items():
                if context.startswith(JOB_STATUS_CONTEXT_PREFIX) and folded not in wanted:
                    desired[context] = (STALE_JOB_STATUS[0], target_url, STALE_JOB_STATUS[1])
        # Passed jobs are only counted in `Fork CI / Tests (AMD)`: a full-matrix run has about 130, and
        # each status is a write. A success is posted only over a failure from an earlier run of the
        # commit, which would otherwise keep showing; so is the cancelled jobs' one.
        desired = {
            context: status
            for context, status in desired.items()
            if status[0] != "success"
            or current.get(context.casefold(), ("", ("success", "", "")))[1][0] != "success"
        }
        changes = sorted(
            (
                (context, status)
                for context, status in desired.items()
                if current.get(context.casefold(), ("", None))[1] != status
            ),
            key=lambda change: (JOB_STATE_RANKS[change[1][0]], change[0]),
        )
        for context, (state, target_url, description) in changes:
            if self.remaining == 0:
                self._defer(pr, fork)
                return None
            self._client.set_status(pr.number, pr.head_sha, state, target_url, description, context=context)
            # Charged per write, so writes made before a later one fails still count.
            self.remaining -= 1
        if key is None:
            return None
        return f"{key}:{counts.passed}:{counts.cancelled}"


def fetch_workflow_state(client: GitHubClient, fork: str) -> str:
    try:
        return client.rest_get(f"repos/{fork}/actions/workflows/{CI_WORKFLOW_FILE}")["state"]
    except GitHubError as e:
        if "404" in str(e) or "Not Found" in str(e):
            return "missing"
        raise


def parse_workflow_run(run: dict[str, Any]) -> WorkflowRun:
    return WorkflowRun(
        id=run["id"],
        path=run["path"],
        html_url=run["html_url"],
        head_sha=run["head_sha"],
        head_repo=(run.get("head_repository") or {}).get("full_name") or "",
        head_branch=run.get("head_branch") or "",
        created_at=parse_github_datetime(run["created_at"]),  # type: ignore[arg-type]
        run_started_at=parse_github_datetime(run.get("run_started_at") or run["created_at"]),  # type: ignore[arg-type]
        updated_at=parse_github_datetime(run["updated_at"]),  # type: ignore[arg-type]
        status=run["status"],
        conclusion=run.get("conclusion"),
        event=run["event"],
        run_attempt=run.get("run_attempt") or 1,
    )


def get_workflow_triggers(workflow: dict[Any, Any]) -> frozenset[str]:
    """The events a parsed workflow file is triggered by."""
    # PyYAML reads the bare `on:` key as the boolean True.
    on = workflow.get("on", workflow.get(True))
    if isinstance(on, str):
        return frozenset({on})
    if isinstance(on, list):
        return frozenset(on)
    if isinstance(on, dict):
        return frozenset(on)
    return frozenset()


def load_workflow_triggers(workflows_dir: Path) -> dict[str, frozenset[str]]:
    """Map each workflow file name of a checkout to the events that trigger it."""
    triggers = {}
    for path in sorted(workflows_dir.glob("*.y*ml")):
        workflow = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        triggers[path.name] = get_workflow_triggers(workflow if isinstance(workflow, dict) else {})
    return triggers


def base_at(pr: PullRequestSnapshot, when: datetime) -> str:
    """The base branch the pull request had at ``when``, from its retargets."""
    base = pr.base_ref
    for changed_at, previous, _ in reversed(pr.base_changes):
        if when < changed_at:
            base = previous
    return base


class BypassFinder:
    """
    Finds project CI runs that bypassed the gate, from the runs apache/airflow recorded.

    It looks at every recent run of a pull request's branch for the events that run workflow
    files from the pull request's merge commit, not only the runs of its head commit, so pushing a
    tampered commit and then one that restores the gate does not hide the tampered run. Both
    signals of the design must hold for a run: it did project CI work, and its own commit changes
    `.github/workflows/`. A run did project CI work when the base branch's version of its
    workflow is not triggered by the run's event (an injected workflow, or a trigger the pull
    request added to an existing one, such as `pull_request` on ci-arm.yml) and a job of it ran,
    or when it is a long ci-amd.yml run whose jobs show more than the gate.
    """

    def __init__(
        self,
        client: GitHubClient,
        *,
        repo: str,
        now: datetime,
        base_triggers: dict[str, frozenset[str]],
        is_gated_base: Callable[[str], bool] = lambda base_ref: True,
    ):
        """:param is_gated_base: whether a base branch has the gate; runs against one without it are project CI by design."""
        self._client = client
        self._repo = repo
        self._now = now
        self._base_triggers = base_triggers
        self._is_gated_base = is_gated_base
        # Pull requests whose matching run could belong to another pull request from the same
        # branch; reported instead of closed.
        self.ambiguous: list[tuple[int, str]] = []
        since = (now - TAMPER_WINDOW).strftime("%Y-%m-%dT%H:%M:%SZ")
        self._runs_by_branch: dict[tuple[str, str], list[WorkflowRun]] = {}
        incomplete = []
        for event in MERGE_REF_EVENTS:
            pages = client.rest_get_pages(
                f"repos/{repo}/actions/runs?event={event}&per_page=100&created=%3E%3D{since}"
            )
            runs = [run for page in pages for run in page["workflow_runs"]]
            total = pages[0]["total_count"] if pages else 0
            # GitHub lists at most 1000 runs for a filtered query; anything beyond is not checked.
            if total > len(runs):
                incomplete.append(f"only {len(runs)} of {total} {event} runs")
            for run in map(parse_workflow_run, runs):
                self._runs_by_branch.setdefault((run.head_repo.casefold(), run.head_branch), []).append(run)
        self.incomplete = (
            f"{', '.join(incomplete)} of the last {TAMPER_WINDOW} could be listed, so the gate tampering "
            "check did not see the rest"
            if incomplete
            else None
        )
        self._did_project_ci: dict[int, bool] = {}
        self._changes_workflows: dict[tuple[str, str], bool | None] = {}
        self._jobs: dict[int, list[dict[str, Any]]] = {}

    def _get_jobs(self, run: WorkflowRun) -> list[dict[str, Any]]:
        if run.id not in self._jobs:
            self._jobs[run.id] = self._client.get_run_jobs(self._repo, run.id)
        return self._jobs[run.id]

    def _did_run_project_ci(self, run: WorkflowRun) -> bool:
        if run.id not in self._did_project_ci:
            if run.event not in self._base_triggers.get(run.workflow_file, frozenset()):
                # A workflow or trigger the base branch does not have, for example a fork-only
                # workflow the pull request adds, did no work in apache/airflow if its jobs all
                # skipped there. Jobs that cannot be listed count as work.
                try:
                    jobs = self._get_jobs(run)
                except GitHubError:
                    result = True
                else:
                    result = (
                        jobs_show_project_ci(jobs, self._now)
                        if run.workflow_file == CI_WORKFLOW_FILE
                        else any(has_job_started(job) and job.get("conclusion") != "skipped" for job in jobs)
                    )
            elif run.workflow_file != CI_WORKFLOW_FILE or not run.is_long_running(self._now):
                result = False
            else:
                result = jobs_show_project_ci(self._get_jobs(run), self._now)
            self._did_project_ci[run.id] = result
        return self._did_project_ci[run.id]

    def find_gated_runs(self, pr: PullRequestSnapshot) -> list[WorkflowRun]:
        """
        Completed ci-amd.yml pull_request runs of the pull request's branch that only gated it, or
        that a newer push cancelled before they did any project CI work.

        A commit that changes workflows could do project CI work under the gate's name within its
        time limit, so its runs are kept as evidence, as are runs whose change set is too large
        to check. The jobs read are those of the latest attempt, and deleting a run deletes every
        attempt, so a re-run is kept when an earlier attempt may have run project CI. One whose
        earlier attempts only waited for approval ran nothing before: approving a contributor's
        held run re-runs it as a new attempt.
        """
        if not pr.head_repo:
            return []
        return [
            run
            for run in self._runs_by_branch.get((pr.head_repo.casefold(), pr.head_ref), [])
            if run.workflow_file == CI_WORKFLOW_FILE
            and run.event == "pull_request"
            and run.status == "completed"
            and run.run_attempt <= MAX_GATED_RUN_ATTEMPTS
            and not self._did_run_project_ci(run)
            and (
                is_gated_skip_run(self._get_jobs(run), self._now)
                or is_cancelled_gate_run(self._get_jobs(run), self._now)
            )
            and self._earlier_attempts_awaited_approval(run)
            and self._commit_changes_workflows(run, pr.base_ref) is False
        ]

    def _earlier_attempts_awaited_approval(self, run: WorkflowRun) -> bool:
        """Whether every attempt before the latest one ended waiting for approval, so it ran no jobs."""
        for attempt in range(1, run.run_attempt):
            try:
                conclusion = self._client.rest_get(
                    f"repos/{self._repo}/actions/runs/{run.id}/attempts/{attempt}"
                ).get("conclusion")
            except GitHubError as e:
                console_print(f"[warning]Run {run.id} is kept: attempt {attempt} cannot be read: {e}[/]")
                return False
            if conclusion != "action_required":
                return False
        return True

    def find_latest_gated_run(
        self, pr: PullRequestSnapshot, *, defer_active: bool = False
    ) -> WorkflowRun | None:
        """Find the current commit's original gated run, even after the tampering window."""
        if not pr.head_repo or not pr.head_ref:
            return None
        # Fork workflow runs do not reliably identify their pull request.
        # Do not rerun a workflow when its ownership is ambiguous.
        owner = pr.head_repo.split("/", 1)[0]
        pulls = self._client.rest_get(
            f"repos/{self._repo}/pulls?head={quote(owner, safe='')}:{quote(pr.head_ref, safe='')}"
            "&state=all&per_page=100",
            paginate=True,
        )
        for pull in pulls:
            if pull["number"] == pr.number:
                continue
            closed_at = parse_github_datetime(pull.get("closed_at"))
            if closed_at is None or closed_at >= pr.created_at:
                return None
        path = (
            f"repos/{self._repo}/actions/workflows/{CI_WORKFLOW_FILE}/runs?event=pull_request"
            f"&branch={quote(pr.head_ref, safe='')}&head_sha={pr.head_sha}&per_page=100"
        )
        runs = [
            run
            for raw in self._client.rest_get(path).get("workflow_runs", [])
            if (run := parse_workflow_run(raw)).head_repo.casefold() == pr.head_repo.casefold()
            and run.head_branch == pr.head_ref
            and run.head_sha == pr.head_sha
            and run.event == "pull_request"
            and run.workflow_file == CI_WORKFLOW_FILE
            and run.created_at >= pr.created_at
            and (pr.last_base_change_at is None or run.created_at >= pr.last_base_change_at)
        ]
        # A cancelled gate-only duplicate must not hide an older
        # eligible workflow. Keep runs that may have done project CI.
        latest = None
        for run in sorted(runs, key=lambda run: (run.created_at, run.id), reverse=True):
            if (
                run.status == "completed"
                and run.conclusion == "cancelled"
                and run.run_attempt == 1
                and not self._did_run_project_ci(run)
                and is_cancelled_gate_run(self._get_jobs(run), self._now)
                and self._commit_changes_workflows(run, pr.base_ref) is False
            ):
                continue
            latest = run
            break
        if (
            defer_active
            and latest is not None
            and latest.run_attempt == 1
            and latest.status in ("queued", "waiting", "in_progress", "requested", "pending")
            and self._commit_changes_workflows(latest, pr.base_ref) is False
        ):
            jobs = self._get_jobs(latest)
            # An incomplete job listing does not establish that project CI
            # has started. Require positive evidence of actual project work.
            expected_names = GATED_RUN_JOB_NAMES | {GATE_JOB_NAME}
            project_ci_started = any(
                job["name"] not in expected_names
                and has_job_started(job)
                and job.get("conclusion") != "skipped"
                for job in jobs
            )
            if not project_ci_started:
                raise PullRequestChangedError(
                    "matching project CI workflow is still active; deferring release"
                )
        # Workflow changes can hold a run in action_required with no jobs. A
        # write-authorized label is explicit approval of that original run.
        if (
            latest is not None
            and latest.run_attempt == 1
            and latest.status == "completed"
            and latest.conclusion == "action_required"
        ):
            return latest
        if (
            latest is None
            or latest.status != "completed"
            or latest.run_attempt != 1
            or self._did_run_project_ci(latest)
            or not is_gated_skip_run(self._get_jobs(latest), self._now)
            or self._commit_changes_workflows(latest, pr.base_ref) is not False
        ):
            return None
        return latest

    def _commit_changes_workflows(self, run: WorkflowRun, base_ref: str) -> bool | None:
        """Whether the run's commit changes workflows against the base; None when not knowable."""
        key = (run.head_sha, base_ref)
        if key not in self._changes_workflows:
            owner = run.head_repo.split("/", 1)[0]
            # The compare API returns `files` only on its first page; later pages list commits.
            files = self._client.rest_get(
                f"repos/{self._repo}/compare/{base_ref}...{owner}:{run.head_sha}?per_page=1"
            ).get("files")
            if not isinstance(files, list):
                self._changes_workflows[key] = None
            elif touches(changed_paths(files), (".github/workflows/",)):
                self._changes_workflows[key] = True
            else:
                # The compare API lists at most 300 files; a workflow change could be beyond them.
                self._changes_workflows[key] = None if len(files) >= COMPARE_FILES_CAP else False
        return self._changes_workflows[key]

    def _other_pull_requests(self, pr: PullRequestSnapshot) -> list[int]:
        """Other pull requests from the same branch that were open within the tampering window."""
        owner = pr.head_repo.split("/", 1)[0]  # type: ignore[union-attr]
        pulls = self._client.rest_get(
            f"repos/{self._repo}/pulls?head={quote(owner, safe='')}:{quote(pr.head_ref, safe='')}"
            "&state=all&per_page=100",
            paginate=True,
        )
        window_start = self._now - TAMPER_WINDOW
        active_pulls = []
        for pull in pulls:
            if pull["number"] == pr.number:
                continue
            closed_at_str = pull.get("closed_at")
            if closed_at_str is None:
                active_pulls.append(pull["number"])
            else:
                closed_at = parse_github_datetime(closed_at_str)
                if closed_at is not None and closed_at >= window_start:
                    active_pulls.append(pull["number"])
        return active_pulls

    def find(self, pr: PullRequestSnapshot) -> str | None:
        if not pr.head_repo:
            return None
        # Runs are listed per fork branch: GitHub records no pull request on runs from forks.
        runs = self._runs_by_branch.get((pr.head_repo.casefold(), pr.head_ref), [])
        # Runs before `use project ci` was removed were legitimate. Runs before a maintainer
        # reopened the pull request were already acted on; reopening without restoring the gate
        # triggers a new run, which is caught again.
        not_before = max(
            (t for t in (pr.last_project_ci_unlabel_at, pr.last_reopened_at) if t is not None), default=None
        )
        for run in sorted(runs, key=lambda r: r.created_at, reverse=True):
            if not_before is not None and run.created_at <= not_before:
                continue
            # A pilot's pull request created before they joined was not gated until then.
            if pr.pilot_joined_at is not None and run.created_at < pr.pilot_joined_at:
                continue
            base_ref = base_at(pr, run.created_at)
            # Project CI against a base branch without the gate is what its gate job decides.
            if not self._is_gated_base(base_ref):
                continue
            if not self._did_run_project_ci(run):
                continue
            # A change set too large to list fails closed: padding a tampered commit past the
            # compare API's cap must not hide the workflow change.
            if self._commit_changes_workflows(run, base_ref) is not False:
                others = self._other_pull_requests(pr)
                if others:
                    self.ambiguous.append(
                        (
                            pr.number,
                            f"project CI run {run.html_url} may have bypassed the gate, but it could also "
                            f"belong to {', '.join(f'#{n}' for n in others)} from the same branch; not closed, "
                            "check it",
                        )
                    )
                    return None
                return run.html_url
        return None


def get_gate_wiring(workflow_text: str | None) -> Any:
    """
    The parts of a ci-amd.yml that make up the gate: its job, how build-info depends on it, the
    jobs that run when the gate skips build-info, the names of all jobs, and the workflow-level
    triggers and settings that every job, the gate included, runs with.

    A file that is not a workflow mapping yields an object equal to nothing, so a pull request
    breaking the workflow counts as changing the gate rather than escaping the check. So does a
    file with YAML aliases, which ci-amd.yml does not use: an alias nested in itself expands
    exponentially when compared.
    """
    if workflow_text is None:
        return None
    try:
        if any(isinstance(event, yaml.AliasEvent) for event in yaml.parse(workflow_text)):
            return object()
        workflow = yaml.safe_load(workflow_text)
    except yaml.YAMLError:
        return object()
    jobs = workflow.get("jobs") if isinstance(workflow, dict) else None
    if not isinstance(jobs, dict):
        return object()
    build_info = jobs.get("build-info")
    build_info = build_info if isinstance(build_info, dict) else {}
    return (
        jobs.get("gate"),
        build_info.get("needs"),
        build_info.get("if"),
        find_jobs_run_when_gated(jobs),
        get_job_names(jobs),
        workflow.get("on", workflow.get(True)),
        workflow.get("defaults"),
        workflow.get("env"),
        workflow.get("permissions"),
        workflow.get("concurrency"),
    )


# A job whose `if` calls one of these runs although a job it needs was skipped: GitHub prefixes
# `success() &&` only to an `if` without one, so even `success() || true` runs. Function names are
# case-insensitive in GitHub expressions.
STATUS_CHECK_FUNCTION = re.compile(r"\b(?:always|success|failure|cancelled)\s*\(", re.IGNORECASE)


def find_jobs_run_when_gated(jobs: dict[Any, Any]) -> list[tuple[Any, Any]]:
    """
    The definitions of the jobs that run when the gate leaves a pull request to fork CI.

    The gate succeeds then and skips build-info. A job runs if its `if` calls a status check
    function, or if every job it needs runs, so also one that only needs a job that runs, such
    as `ci-passed`. Such a job reports in apache/airflow whatever it is defined to, `CI passed`
    included, so its whole definition is part of the gate. Anything unexpected counts as running.
    """
    runs: dict[Any, bool] = {"gate": True, "build-info": False}

    def has_status_check(job: Any) -> bool:
        if not isinstance(job, dict):
            return True
        condition = job.get("if")
        if condition is None or isinstance(condition, bool):
            return False
        return not isinstance(condition, str) or bool(STATUS_CHECK_FUNCTION.search(condition))

    def get_needs(job: Any) -> list[Any]:
        needs = job.get("needs")
        needs = needs if isinstance(needs, list) else [needs] if needs is not None else []
        # A need that cannot be a job id stands for a job that is not in the workflow.
        return [need if isinstance(need, (str, int, float, bool)) else object() for need in needs]

    def is_run(job_id: Any, seen: frozenset[Any]) -> bool:
        if job_id not in runs:
            job = jobs.get(job_id)
            # A cycle, which GitHub rejects anyway, or a need that is not a job of the workflow.
            if job_id in seen or job_id not in jobs:
                return True
            runs[job_id] = has_status_check(job) or all(
                is_run(need, seen | {job_id}) for need in get_needs(job)
            )
        return runs[job_id]

    return sorted(
        (
            (job_id, job)
            for job_id, job in jobs.items()
            if job_id not in ("gate", "build-info") and is_run(job_id, frozenset())
        ),
        key=lambda entry: repr(entry[0]),
    )


def get_job_names(jobs: dict[Any, Any]) -> list[tuple[Any, Any, Any]]:
    """
    The name of every job, with its matrix when the name may read it.

    GitHub treats a skipped required check as passed, so a job renamed to `CI passed` satisfies
    the merge ruleset in a run the gate left to fork CI, where it is skipped. A job without a name
    is named after its id, which cannot contain the space that `CI passed` has.
    """
    names = []
    for job_id, job in jobs.items():
        name = job.get("name") if isinstance(job, dict) else job
        reads_matrix = name is not None and not (isinstance(name, str) and "${{" not in name)
        strategy = job.get("strategy") if isinstance(job, dict) and reads_matrix else None
        names.append((job_id, name, strategy))
    return sorted(names, key=lambda entry: repr(entry[0]))


def is_own_pilot_change(base_text: str | None, head_text: str | None, author_login: str) -> bool:
    """Whether a gate configuration differs from the base only in the author's own pilot entry."""
    if base_text is None or head_text is None:
        return False
    try:
        base = parse_config(base_text)
        head = parse_config(head_text)
    except (ValueError, TypeError, AttributeError):
        # Valid TOML of the wrong shape, such as `pilot = []`, is no permitted change either.
        return False
    base_pilot = {login.casefold(): joined for login, joined in base.pilot.items()}
    head_pilot = {login.casefold(): joined for login, joined in head.pilot.items()}
    changed = {
        login
        for login in base_pilot.keys() | head_pilot.keys()
        if base_pilot.get(login) != head_pilot.get(login)
    }
    return replace(head, pilot=base.pilot) == base and changed <= {author_login.casefold()}


class PullRequestChangedError(RuntimeError):
    """The pull request's head or base changed while it was checked; the next run checks it again."""


def list_pull_request_files(client: GitHubClient, repo: str, pr: PullRequestSnapshot) -> list[dict[str, Any]]:
    """
    The files the pull request changes, as listed for the head commit and base of the snapshot.

    :raises PullRequestChangedError: when the head commit or the base changed while they were listed.
    """
    files = client.rest_get(f"repos/{repo}/pulls/{pr.number}/files?per_page=100", paginate=True)
    # The listing is of the pull request as it is now, while the head commit recorded as checked
    # and the base whose gate configuration classifies the result are those read at the start
    # of the run: a push in between would record another commit's files, and after a retarget the
    # files would be judged with the old base's gate configuration.
    current = client.rest_get(f"repos/{repo}/pulls/{pr.number}")
    current_head = current["head"]["sha"]
    if current_head != pr.head_sha:
        raise PullRequestChangedError(
            f"head moved from {pr.head_sha[:8]} to {current_head[:8]} while its files were listed"
        )
    current_base = current["base"]["ref"]
    if current_base != pr.base_ref:
        raise PullRequestChangedError(
            f"base changed from {pr.base_ref} to {current_base} while its files were listed"
        )
    return files


class GateChangeFinder:
    """Finds how a pull request changes the fork CI gate, from its changed files."""

    def __init__(self, client: GitHubClient, *, repo: str):
        self._client = client
        self._repo = repo

    def _merge_base(self, pr: PullRequestSnapshot) -> str:
        # The pull request's changes are against the merge base, not the base branch's tip, which
        # may have moved on: comparing with the tip would count others' later changes as its own.
        owner = (pr.head_repo or "").split("/", 1)[0]
        compare = self._client.rest_get(
            f"repos/{self._repo}/compare/{quote(pr.base_ref, safe='')}...{owner}:{pr.head_sha}?per_page=1"
        )
        return compare["merge_base_commit"]["sha"]

    @staticmethod
    def _changes_gate_wiring(base_text: str | None, head_text: str | None) -> bool:
        # The head version is the contributor's: a workflow that the comparison fails on, such as
        # one with a needs chain deeper than the recursion limit, counts as a change.
        try:
            return get_gate_wiring(base_text) != get_gate_wiring(head_text)
        except Exception:
            return True

    def find(self, pr: PullRequestSnapshot, list_files: Callable[[], list[dict[str, Any]]]) -> str | None:
        """:param list_files: ``list_pull_request_files`` of the pull request."""
        files = list_files()
        # A listing at GitHub's cap may leave out a gate file, so it is not trusted.
        if len(files) >= PULL_REQUEST_FILES_CAP:
            return f"it changes {len(files)} or more files, more than GitHub lists, so the gate cannot be checked"
        paths = set(changed_paths(files))
        for path in sorted(GATE_PROTECTED_PATHS & paths):
            return f"it changes `{path}`"
        if not paths & {GATE_CONFIG_PATH, CI_WORKFLOW_PATH}:
            return None
        head_repo = pr.head_repo or ""
        merge_base = self._merge_base(pr)
        if GATE_CONFIG_PATH in paths and not is_own_pilot_change(
            read_file(self._client, self._repo, GATE_CONFIG_PATH, merge_base),
            read_file(self._client, head_repo, GATE_CONFIG_PATH, pr.head_sha),
            pr.author_login,
        ):
            return f"it changes `{GATE_CONFIG_PATH}` beyond the author's own `[pilot]` entry"
        if CI_WORKFLOW_PATH in paths and self._changes_gate_wiring(
            read_file(self._client, self._repo, CI_WORKFLOW_PATH, merge_base),
            read_file(self._client, head_repo, CI_WORKFLOW_PATH, pr.head_sha),
        ):
            return (
                f"it changes the `gate` job of `{CI_WORKFLOW_PATH}`, a job that runs when the gate "
                "leaves a pull request to fork CI, the name of a job, or the workflow-level triggers or "
                "settings they run with"
            )
        return None


COMMENTS_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $cursor: String) {
  repository(owner: $owner, name: $name) { pullRequest(number: $number) {
    comments(first: 100, after: $cursor) {
      pageInfo { hasNextPage endCursor }
      nodes { databaseId body createdAt author { login } }
    }
  } }
}
"""


def find_state_comment(client: GitHubClient, repo: str, pr: PullRequestSnapshot) -> PullRequestSnapshot:
    """Page through the remaining comments of a long pull request for its state comment."""
    owner, name = repo.split("/", 1)
    cursor = pr.comments_cursor
    while cursor is not None:
        comments = client.graphql(
            COMMENTS_QUERY, {"owner": owner, "name": name, "number": pr.number, "cursor": cursor}
        )["repository"]["pullRequest"]["comments"]
        for c in comments.get("nodes") or []:
            if not _is_bot(_login(c.get("author"))) and c.get("createdAt"):
                t = parse_github_datetime(c["createdAt"])
                pr = replace(pr, last_comment_at=max(filter(None, (pr.last_comment_at, t)), default=t))
        found = find_marker_comment(comments["nodes"])
        if found is not None:
            marker, comment_id, body, error = found
            return replace(
                pr,
                marker=marker,
                marker_comment_id=comment_id,
                marker_comment_body=body,
                marker_error=error,
                comments_cursor=None,
            )
        cursor = comments["pageInfo"]["endCursor"] if comments["pageInfo"]["hasNextPage"] else None
    return replace(pr, comments_cursor=None)


def read_head_status(client: GitHubClient, repo: str, pr: PullRequestSnapshot) -> PullRequestSnapshot:
    """Read the reconciler's statuses from the head commit, for a snapshot that could not."""
    # Every page: with job statuses a commit can carry more than 100 contexts, and a missed `CI passed`
    # success would not be revoked.
    statuses = {
        status["context"]: status
        for status in client.rest_get(
            f"repos/{repo}/commits/{pr.head_sha}/status?per_page=100", paginate=True, items_key="statuses"
        )
    }
    status = statuses.get(STATUS_CONTEXT)
    ci_passed = statuses.get(CI_PASSED_CONTEXT)
    ci_run_started = statuses.get(CI_RUN_STARTED_CONTEXT)
    return replace(
        pr,
        current_status=(
            (status["state"], status.get("target_url") or "", status.get("description") or "")
            if status
            else None
        ),
        status_created_at=parse_github_datetime(status.get("created_at") or "") if status else None,
        ci_passed_state=ci_passed["state"] if ci_passed else None,
        ci_passed_description=ci_passed.get("description") if ci_passed else None,
        ci_run_started_state=ci_run_started["state"] if ci_run_started else None,
        head_status_unread=False,
    )


def compare_tested_merge(
    client: GitHubClient, repo: str, pr: PullRequestSnapshot, tested: ForkRunMerge
) -> BaseCheck | None:
    """
    Check the merge a fork run reports it tested against GitHub; None when it does not hold.

    The run's own report is trusted as far as its green result is: both come from the workflow of
    the head commit, which a pull request changing CI-defining files does not get trusted with. The
    reported commit must still be on the pull request's base branch and have the reported merge base
    with the head commit, so that the merge is the one project CI would test.
    """
    if tested.base_ref != pr.base_ref:
        console_print(
            f"[warning]#{pr.number}: the fork run merged with {tested.base_ref}, not {pr.base_ref}[/]"
        )
        return None
    owner = (pr.head_repo or "").split("/", 1)[0]
    base_ref = quote(pr.base_ref, safe="")
    try:
        head_side = client.rest_get(
            f"repos/{repo}/compare/{tested.base_sha}...{owner}:{pr.head_sha}?per_page=1"
        )
        base_side = client.rest_get(f"repos/{repo}/compare/{tested.base_sha}...{base_ref}?per_page=1")
        merge_base = head_side["merge_base_commit"]["sha"]
        status = base_side["status"]
        behind = base_side["ahead_by"]
    except (GitHubError, KeyError, TypeError) as e:
        console_print(f"[warning]#{pr.number}: could not check the merge the fork run tested: {e}[/]")
        return None
    if merge_base != tested.merge_base or status not in ("ahead", "identical"):
        console_print(
            f"[warning]#{pr.number}: the fork run's merge with {tested.base_sha} does not match GitHub "
            f"(merge base {merge_base}, {pr.base_ref} {status})[/]"
        )
        return None
    return BaseCheck(tested.base_sha, behind, (), merged=True)


def compare_with_base(
    client: GitHubClient,
    repo: str,
    pr: PullRequestSnapshot,
    *,
    find_tested_merge: Callable[[], ForkRunMerge | None] = lambda: None,
) -> BaseCheck | None:
    """
    Compare the base a fork run tested with the base branch; None when not readable.

    A fork run that reports the merge it tested is checked with ``compare_tested_merge``, and gets
    None when the merge does not hold. Otherwise it tested the head commit, so its base is the merge
    base with the base branch. Two
    three-dot compares from it give the files the pull request changes and the files the base branch
    changed since; a file in both means the merged result differs from what the fork run tested
    in a file the pull request changes. Compares list at most 300 files (on their first page, which
    ``per_page`` does not limit): a pull request with more is listed with the files endpoint instead,
    while a base branch that changed more cannot be checked until the branch is rebased.

    :param find_tested_merge: the merge the fork run reports it tested, None when it reports none;
        raises GitHubError when the report cannot be read.
    """
    try:
        tested = find_tested_merge()
    except GitHubError as e:
        console_print(f"[warning]#{pr.number}: could not read which merge the fork run tested: {e}[/]")
        return None
    if tested is not None:
        # The jobs tested that merge, not the head commit as it is, so the head commit's own base
        # says nothing about what was tested.
        return compare_tested_merge(client, repo, pr, tested)
    owner = (pr.head_repo or "").split("/", 1)[0]
    base_ref = quote(pr.base_ref, safe="")
    try:
        head_side = client.rest_get(f"repos/{repo}/compare/{base_ref}...{owner}:{pr.head_sha}?per_page=1")
        merge_base = head_side["merge_base_commit"]["sha"]
        behind = head_side["behind_by"]
        base_side = (
            client.rest_get(f"repos/{repo}/compare/{merge_base}...{base_ref}?per_page=1") if behind else {}
        )
        head_files = head_side.get("files") or []
        if len(head_files) >= COMPARE_FILES_CAP:
            head_files = client.rest_get(f"repos/{repo}/pulls/{pr.number}/files?per_page=100", paginate=True)
    except (GitHubError, KeyError, TypeError) as e:
        console_print(f"[warning]#{pr.number}: could not compare with {pr.base_ref}: {e}[/]")
        return None
    base_files = base_side.get("files") or []
    if len(head_files) >= PULL_REQUEST_FILES_CAP or len(base_files) >= COMPARE_FILES_CAP:
        return BaseCheck(merge_base, behind, None)
    overlap = set(changed_paths(head_files)) & set(changed_paths(base_files))
    return BaseCheck(merge_base, behind, tuple(sorted(overlap)))


def check_head_repo_unavailable(client: GitHubClient, repo: str, pr_number: int) -> bool:
    try:
        pr_data = client.rest_get(f"repos/{repo}/pulls/{pr_number}")
        if not isinstance(pr_data, dict):
            return False
        return (pr_data.get("head") or {}).get("repo") is None
    except Exception:
        return False


def find_heads_shared_across_bases(prs: Iterable[PullRequestSnapshot]) -> set[str]:
    """Head commits of more than one pull request whose bases differ."""
    bases_by_head: dict[str, set[str]] = {}
    for pr in prs:
        bases_by_head.setdefault(pr.head_sha, set()).add(pr.base_ref)
    return {head for head, bases in bases_by_head.items() if len(bases) > 1}


@dataclass(frozen=True)
class DraftChange:
    """A draft state change, applied by the monitor's draft-state job rather than the reconciler."""

    number: int
    node_id: str
    draft: bool
    # Remove `fork ci required` once the pull request is undrafted.
    release: bool = False


def count_plan_writes(plan: Plan) -> int:
    """The writes applying the plan takes, the draft change of the draft-state job included."""
    return (
        bool(plan.add_labels)
        + len(plan.remove_labels)
        + len(plan.new_comments)
        + (plan.marker_comment is not None)
        + (plan.status is not None)
        + (plan.ci_passed is not None)
        + (plan.ci_run_started is not None)
        + plan.close
        + (plan.draft is not None)
    )


def limit_plan(plan: Plan, budget: int) -> Plan:
    """
    The plan, or when its writes exceed the budget, only its write of a `CI passed` that is not a success.

    A merge must not wait for a later run: a `CI passed` that no longer holds is withdrawn at once. The
    rest is written by a later run, which plans it again from what the pull request then shows: the
    new comments go with the state comment that records them, so none is posted twice.
    """
    writes = count_plan_writes(plan)
    withheld = plan.ci_passed if plan.ci_passed is not None and plan.ci_passed[0] != "success" else None
    # A plan that would keep all its writes is not limited, even once exempt writes exhausted the budget.
    if plan.state in URGENT_STATES or writes <= budget or writes == (withheld is not None):
        return plan
    return Plan(state=plan.state, ci_passed=withheld, attention=plan.attention, unknown=plan.unknown)


def apply_plan(
    client: GitHubClient,
    pr: PullRequestSnapshot,
    plan: Plan,
    *,
    rerun_run_id: int | None = None,
    approve_run_id: int | None = None,
) -> DraftChange | None:
    """
    Apply the plan, except for the draft state change, which is returned.

    GitHub authorises draft changes against `contents: write`, which the reconciler, running
    Breeze and its dependencies, does not get; a separate job with no other code applies them.
    """
    draft_change = None
    if plan.draft is not None:
        verb = "convert to draft" if plan.draft else "mark ready for review"
        console_print(f"[info]#{pr.number}: {verb} (left to the draft-state job)[/]")
        draft_change = DraftChange(pr.number, pr.node_id, plan.draft)
    if plan.add_labels:
        client.add_labels(pr.number, plan.add_labels)
    for label in plan.remove_labels:
        if label != LABEL_FORK_CI_REQUIRED:
            client.remove_label(pr.number, label)
    # New comments go before the state comment records the new state: the state recorded there is
    # what the next run compares with, so a failure on the way posts them again rather than never.
    # They carry no marker, so the state comment stays the earliest bot comment with one.
    for comment in plan.new_comments:
        client.create_comment(pr.number, comment)
    if plan.marker_comment is not None:
        if pr.marker_comment_id is not None:
            client.update_comment(pr.number, pr.marker_comment_id, plan.marker_comment)
        else:
            client.create_comment(pr.number, plan.marker_comment)
    if plan.status is not None:
        client.set_status(pr.number, pr.head_sha, *plan.status)
    if plan.ci_passed is not None:
        client.set_status(pr.number, pr.head_sha, *plan.ci_passed, context=CI_PASSED_CONTEXT)
    if plan.ci_run_started is not None:
        client.set_status(pr.number, pr.head_sha, *plan.ci_run_started, context=CI_RUN_STARTED_CONTEXT)
    if plan.close:
        client.close(pr.number)
    # Approval and rerun are alternatives. A held run cannot be rerun; a finished
    # gate-only run should not be approved. Never unblock on transient failures.
    if rerun_run_id is not None and approve_run_id is not None:
        raise ValueError("Cannot both approve and rerun a workflow")
    selected_run_id = approve_run_id if approve_run_id is not None else rerun_run_id
    if selected_run_id is not None:
        try:
            if approve_run_id is not None:
                client.approve_run(pr.number, selected_run_id)
            else:
                client.rerun_run(pr.number, selected_run_id)
        except GitHubError as e:
            if e.is_transient:
                raise
            plan.rerun_refused = True
            plan.attention.append(
                f"Workflow run {selected_run_id} is unavailable; project CI requires a new run"
            )
    # Last, because the label is what brings the pull request back to the next run: when an
    # earlier mutation fails, the next run retries the release instead of losing track of it.
    # A release that undrafts leaves it to the draft-state job, for the same reason.
    if LABEL_FORK_CI_REQUIRED in plan.remove_labels:
        if draft_change is not None and not draft_change.draft:
            draft_change = replace(draft_change, release=True)
        else:
            client.remove_label(pr.number, LABEL_FORK_CI_REQUIRED)
    return draft_change


def _escape_slack(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# A pull request on the maintainers' turn for longer than this is listed in the daily digest. About
# two thirds of the pilot's pull requests (November and December 2026) had a first review within three
# days, so a longer wait is usually one that nobody picked up.
MAINTAINER_TURN_DIGEST_AFTER = timedelta(days=3)
# The digest is posted by the first scheduled run at or after this hour (UTC) of each day.
MAINTAINER_TURN_DIGEST_HOUR = 8
# A run that could not read every pull request leaves the digest to the next run, but from this hour
# (UTC) it posts it anyway, saying how many it missed, so one pull request that always fails does
# not hold it back for the day.
MAINTAINER_TURN_DIGEST_LATEST_HOUR = 12
# Longest waits first; the rest are counted. Keeps the message within Slack's limits.
MAINTAINER_TURN_DIGEST_MAX_ITEMS = 25
DIGEST_DATE_KEY = "maintainer_turn_digest_date"


@dataclass(frozen=True)
class MaintainerTurnWait:
    number: int
    since: datetime
    action: str


def find_maintainer_turn_wait(pr: PullRequestSnapshot, plan: Plan) -> MaintainerTurnWait | None:
    """
    When a gated pull request has been on the maintainers' turn since, and what they do next.

    The turn starts when the state comment's state began for the head commit, so a push starts it
    again, and so do marking the pull request ready for review and a maintainer's review. None when it
    is not the maintainers' turn, or while a maintainer's review other than an approval is newer than
    the author's last push, comment, review or ready for review: the author has yet to answer it.
    """
    if plan.close:
        return None
    try:
        marker = parse_marker(plan.marker_comment) if plan.marker_comment is not None else pr.marker
    except ValueError:
        return None
    if marker is None or marker.sha != pr.head_sha:
        return None
    case = find_turn_case(
        marker.state,
        author_draft=_is_author_draft(pr),
        base=marker.base if marker.state == ForkState.GREEN.value else None,
    )
    turn = TURNS.get(case)
    if turn is None or turn.owner != Owner.MAINTAINERS:
        return None
    # The marker does not keep a base judged too old since, so a green run is on the maintainers'
    # turn only while `CI passed` says success; otherwise it asks the author to rebase.
    ci_passed_state = plan.ci_passed[0] if plan.ci_passed is not None else pr.ci_passed_state
    if marker.state == ForkState.GREEN.value and ci_passed_state != "success":
        return None
    author_since = max(filter(None, (marker.since, pr.last_author_activity_at, pr.last_ready_for_review_at)))
    if (
        pr.last_maintainer_review_at is not None
        and pr.last_maintainer_review_state != "APPROVED"
        and pr.last_maintainer_review_at > author_since
    ):
        return None
    since = max(filter(None, (marker.since, pr.last_ready_for_review_at, pr.last_maintainer_review_at)))
    return MaintainerTurnWait(number=pr.number, since=since, action=turn.action)


def read_digest_date(reported_file: Path | None) -> str | None:
    """The day (UTC, ISO format) of the last posted maintainer turn digest, as the record holds it."""
    if reported_file is None:
        return None
    try:
        previous = json.loads(reported_file.read_text())
    except (OSError, ValueError):
        return None
    value = previous.get(DIGEST_DATE_KEY) if isinstance(previous, dict) else None
    return value if isinstance(value, str) else None


def build_maintainer_turn_digest(
    waits: Iterable[MaintainerTurnWait], *, now: datetime
) -> tuple[list[tuple[int, str]], int]:
    """The waits longer than ``MAINTAINER_TURN_DIGEST_AFTER``, longest first, and how many more there are."""
    long_waits = sorted(
        (wait for wait in waits if now - wait.since > MAINTAINER_TURN_DIGEST_AFTER),
        key=lambda wait: (wait.since, wait.number),
    )
    items = [
        (wait.number, f"{(now - wait.since).days} days: {wait.action}")
        for wait in long_waits[:MAINTAINER_TURN_DIGEST_MAX_ITEMS]
    ]
    return items, max(len(long_waits) - MAINTAINER_TURN_DIGEST_MAX_ITEMS, 0)


def build_slack_payload(
    *,
    unknown: list[tuple[int, str]],
    attention: list[tuple[int, str]],
    notes: Sequence[str] = (),
    waiting: Sequence[tuple[int, str]] = (),
    waiting_more: int = 0,
    waiting_unread: int = 0,
    repo: str,
    run_url: str,
    channel: str,
) -> dict[str, Any]:
    """
    The Slack message of a run.

    :param waiting: the daily digest of pull requests long on the maintainers' turn, never left out
        as already reported; ``waiting_more`` counts those beyond it, and ``waiting_unread`` the pull
        requests the run could not read.
    """

    def shorten(text: str) -> str:
        return text if len(text) <= SLACK_ITEM_LIMIT else f"{text[: SLACK_ITEM_LIMIT - 1]}…"

    def item(number: int, reason: str) -> str:
        return f"• <https://github.com/{repo}/pull/{number}|#{number}>: {_escape_slack(shorten(reason))}"

    # Slack rejects a whole message with a section over 3000 characters or more than 50 blocks.
    texts = [f"*Fork CI monitor* (<{run_url}|run>)"]
    texts.extend(f"*Incomplete:* {_escape_slack(shorten(note))}" for note in notes)
    for heading, items in (
        ("*Could not classify or update:*", unknown),
        ("*Attention (expected, for a maintainer to see):*", attention),
        (
            f"*Waiting for maintainers for more than {MAINTAINER_TURN_DIGEST_AFTER.days} days "
            "(daily digest, longest first):*",
            waiting,
        ),
    ):
        if not items:
            continue
        text = heading
        lines = [item(number, reason) for number, reason in items]
        if items is waiting and waiting_more:
            lines.append(f"_and {waiting_more} more_")
        if items is waiting and waiting_unread:
            lines.append(
                f"_{waiting_unread} pull requests could not be read this run, so the list may miss some_"
            )
        for line in lines:
            if len(text) + 1 + len(line) > SLACK_SECTION_LIMIT:
                texts.append(text)
                text = line
            else:
                text = f"{text}\n{line}"
        texts.append(text)
    if len(texts) > SLACK_MAX_BLOCKS:
        hidden = len(texts) - (SLACK_MAX_BLOCKS - 1)
        texts = [*texts[: SLACK_MAX_BLOCKS - 1], f"_{hidden} more sections are in the <{run_url}|run log>._"]
    return {
        "channel": channel,
        "unfurl_links": False,
        "unfurl_media": False,
        "text": "Fork CI monitor needs attention",
        "blocks": [{"type": "section", "text": {"type": "mrkdwn", "text": text}} for text in texts],
    }


def drop_reported(
    reported_file: Path,
    *,
    unknown: list[tuple[int, str]],
    attention: list[tuple[int, str]],
    notes: list[str],
    record: bool = True,
    targeted: bool = False,
    rate_limited_runs: int = 0,
    job_status_failure_runs: dict[int, int] | None = None,
    digest_date: str | None = None,
) -> tuple[list[tuple[int, str]], list[tuple[int, str]], list[str]]:
    """
    Leave out the items the previous run already reported, and record this run's items.

    Only the previous run's items are kept, so an item that went away and comes back is posted
    again. A missing or unreadable file reports everything.

    :param targeted: the run saw only some pull requests, so its new items are added to the record,
        which keeps everything else, the counts included, until the next scheduled run replaces it.
    :param rate_limited_runs: the consecutive runs GitHub rate-limited, recorded for the next run.
    :param job_status_failure_runs: per pull request, the consecutive runs whose job statuses failed,
        recorded for the next run.
    :param digest_date: the day this run posts the maintainer turn digest; without it the record
        keeps the previous one.
    """
    current: dict[str, Any] = {
        "unknown": [list(item) for item in unknown],
        "attention": [list(item) for item in attention],
        "notes": notes,
        "rate_limited_runs": rate_limited_runs,
        "job_status_failure_runs": {
            str(number): runs for number, runs in (job_status_failure_runs or {}).items()
        },
    }
    try:
        previous = json.loads(reported_file.read_text())
    except (OSError, ValueError):
        previous = {}
    if not isinstance(previous, dict):
        previous = {}
    if digest_date is not None:
        current[DIGEST_DATE_KEY] = digest_date
    elif isinstance(previous.get(DIGEST_DATE_KEY), str):
        current[DIGEST_DATE_KEY] = previous[DIGEST_DATE_KEY]
    if record:
        recorded = current
        if targeted:
            recorded = dict(previous)
            for key in ("unknown", "attention", "notes"):
                seen = previous.get(key) or []
                recorded[key] = [*seen, *(stored for stored in current[key] if stored not in seen)]
        reported_file.write_text(json.dumps(recorded, indent=2))

    def drop(key: str, items: list[Any]) -> list[Any]:
        seen = previous.get(key) or []
        return [item for item, stored in zip(items, current[key]) if stored not in seen]

    return drop("unknown", unknown), drop("attention", attention), drop("notes", notes)


def read_run_count(reported_file: Path | None, key: str) -> int | None:
    """A count of consecutive runs the previous run recorded; None without a readable record."""
    if reported_file is None:
        return None
    try:
        previous = json.loads(reported_file.read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(previous, dict):
        return None
    # A record written before the count was kept has none.
    count = previous.get(key, 0)
    return count if isinstance(count, int) and not isinstance(count, bool) else 0


def find_time_since_previous_monitor_run(
    client: GitHubClient, repo: str, *, run_url: str
) -> timedelta | None:
    """
    The time between the previous scheduled monitor run's start and this one's; None when it cannot be told.

    Both starts are read from GitHub, so they are the same boundary of each run, setup included, and a
    failed run or a failed Slack post, which leave the record the monitor carries between runs
    unchanged, still counts. A re-run of this run counts from its previous attempt's start. Only
    scheduled runs are read, since a targeted run posts no job statuses; a run started by hand is not
    among them, so it gets None.
    """
    match = re.search(r"/actions/runs/(\d+)", run_url)
    if match is None:
        return None
    run_id = int(match[1])
    try:
        runs = client.rest_get(
            f"repos/{repo}/actions/workflows/{MONITOR_WORKFLOW_FILE}/runs"
            f"?event=schedule&per_page={MONITOR_RUNS_READ}"
        )["workflow_runs"]
    except Exception as e:
        console_print(f"[warning]Could not read the monitor's earlier runs: {e}[/]")
        return None
    current = next((run for run in runs if run["id"] == run_id), None)
    started = parse_github_datetime(current.get("run_started_at")) if current else None
    if current is None or started is None:
        return None
    # Runs waiting in the concurrency group have not started, so they posted nothing.
    boundaries = [
        start
        for run in runs
        if run["id"] != run_id and run.get("status") not in NOT_STARTED_RUN_STATUSES
        for start in [parse_github_datetime(run.get("run_started_at"))]
        if start is not None and start <= started
    ]
    attempt = current.get("run_attempt") or 1
    if attempt > 1:
        try:
            previous_attempt = client.rest_get(f"repos/{repo}/actions/runs/{run_id}/attempts/{attempt - 1}")
        except Exception as e:
            console_print(f"[warning]Could not read the previous attempt of this run: {e}[/]")
            return None
        previous_start = parse_github_datetime(previous_attempt.get("run_started_at"))
        if previous_start is None:
            return None
        boundaries.append(previous_start)
    if not boundaries:
        return None
    return started - max(boundaries)


def read_job_status_failure_runs(reported_file: Path | None) -> dict[int, int]:
    """Per pull request, the consecutive runs whose job statuses failed, as the previous run recorded."""
    if reported_file is None:
        return {}
    try:
        previous = json.loads(reported_file.read_text())
    except (OSError, ValueError):
        return {}
    counts = previous.get("job_status_failure_runs") if isinstance(previous, dict) else None
    if not isinstance(counts, dict):
        return {}
    return {
        int(number): runs
        for number, runs in counts.items()
        if number.isdigit() and isinstance(runs, int) and not isinstance(runs, bool)
    }


def log_rate_limits(client: GitHubClient) -> None:
    """Log what is left of the token's REST and GraphQL quotas; reading them does not count against them."""
    try:
        resources = client.rest_get("rate_limit")["resources"]
    # Only logged: failing to read the quotas must not fail a run that did its work.
    except Exception as e:
        console_print(f"[warning]Could not read the rate limits: {e}[/]")
        return
    left = ", ".join(
        f"{name} {resources[name]['remaining']}/{resources[name]['limit']}"
        for name in ("core", "graphql")
        if name in resources
    )
    console_print(f"[info]Rate limits left: {left}; rate-limited calls this run: {client.rate_limited}[/]")


class TargetedPullRequests(NamedTuple):
    prs: list[PullRequestSnapshot]
    # The other gated pull requests with the head commit of one of them. A targeted run does not
    # reconcile them, but they decide whether that head commit is shared across bases.
    same_head_others: list[PullRequestSnapshot]


def read_targeted_pull_requests(
    client: GitHubClient,
    configs: BaseGateConfigs,
    numbers: Sequence[int],
    *,
    repo: str,
    unknown: list[tuple[int, str]],
) -> TargetedPullRequests:
    """
    The gated pull requests among these, for a targeted run, and the other gated pull requests with
    the same head commits, from any head branch; those newly gated are labelled.
    """
    try:
        nodes = fetch_open_pull_requests(client, numbers, repo=repo)
        others = [
            number
            for head_sha in dict.fromkeys(node["headRefOid"] for node in nodes)
            for number in find_pull_requests_with_head(client, repo, head_sha)
            if number not in numbers
        ]
        nodes.extend(fetch_open_pull_requests(client, others, repo=repo))
    except GitHubError as e:
        console_print(f"[warning]Pull requests {list(numbers)} are left for the scheduled runs: {e}[/]")
        return TargetedPullRequests(prs=[], same_head_others=[])
    prs = [parse_pull_request(node) for node in nodes]
    labelled = discover(
        client,
        configs,
        [node for node, pr in zip(nodes, prs) if LABEL_FORK_CI_REQUIRED not in pr.labels],
        repo=repo,
        unknown=unknown,
    ).labelled
    for node in nodes:
        if node["number"] in labelled and LABEL_FORK_CI_REQUIRED not in _labels(node):
            node["labels"]["nodes"].append({"name": LABEL_FORK_CI_REQUIRED})
    prs = [parse_pull_request(node) for node in nodes]
    gated = [pr for pr in prs if LABEL_FORK_CI_REQUIRED in pr.labels or pr.number in labelled]
    return TargetedPullRequests(
        prs=[pr for pr in gated if pr.number in numbers],
        same_head_others=[pr for pr in gated if pr.number not in numbers],
    )


@dataclass
class ScheduledWork:
    """
    What only a scheduled run does, because it needs every open pull request in view.

    That is discovery by search, the `CI run started` and `CI passed` statuses of the pull requests
    whose CI runs in apache/airflow, and spending the job status budget.
    """

    prs: list[PullRequestSnapshot]
    # Commit statuses belong to a commit, so a fork `success` posted for any pull request on one of
    # these would also let a pull request with `use project ci` merge. None when they could not be
    # listed: no fork `success` is then posted at all.
    project_ci_heads: set[str] | None
    job_status_budget: int
    plan_budget: int
    ci_passed_written: list[int]
    notes: list[str]

    @classmethod
    def label_and_report(
        cls,
        client: GitHubClient,
        configs: BaseGateConfigs,
        *,
        repo: str,
        now: datetime,
        run_url: str,
        unknown: list[tuple[int, str]],
    ) -> ScheduledWork:
        """
        Label the newly gated pull requests and list every gated one.

        Also report `CI run started`, and recover `CI passed`, for the pull requests whose CI runs in
        apache/airflow, and compute the job status budget that leaves.
        """
        discovery = discover_by_search(client, configs, repo=repo, now=now, unknown=unknown)
        labelled = discovery.labelled
        prs = [
            parse_pull_request(node)
            for node in _search(
                client,
                PASS_TWO_QUERY % {"page": PASS_TWO_PAGE_SIZE, **PASS_TWO_CONTEXTS},
                f'repo:{repo} is:pr is:open label:"{LABEL_FORK_CI_REQUIRED}"',
            )
        ]
        found = {pr.number for pr in prs}
        unlisted = [number for number in labelled if number not in found]
        try:
            prs.extend(
                parse_pull_request(node) for node in fetch_open_pull_requests(client, unlisted, repo=repo)
            )
        except GitHubError as e:
            console_print(f"[warning]Pull requests {unlisted} are left for the next run: {e}[/]")
        notes: list[str] = []
        try:
            ci_run_started_writes = len(
                report_project_ci_runs_started(
                    client, repo=repo, skip={*labelled, *(pr.number for pr in prs)}
                )
            )
        except Exception as e:
            console_print(f"[error]Reporting `{CI_RUN_STARTED_CONTEXT}` for project CI failed: {e}[/]")
            # Writes made before the failure are not known, so the whole allowance is charged.
            ci_run_started_writes = MAX_CI_RUN_STARTED_PER_RUN
            notes.append(f"reporting `{CI_RUN_STARTED_CONTEXT}` for project CI failed: {describe_error(e)}")
        project_ci_heads: set[str] | None
        try:
            project_ci_heads = find_project_ci_label_heads(client, repo)
            ci_passed_reserved = min(MAX_PROJECT_CI_PASSED_PER_RUN, len(project_ci_heads))
        except Exception as e:
            console_print(f"[error]Listing the pull requests with `{LABEL_USE_PROJECT_CI}` failed: {e}[/]")
            project_ci_heads = None
            ci_passed_reserved = MAX_PROJECT_CI_PASSED_PER_RUN
            notes.append(
                f"listing the pull requests with `{LABEL_USE_PROJECT_CI}` failed: {describe_error(e)}"
            )
        since_previous_run = find_time_since_previous_monitor_run(client, repo, run_url=run_url)
        job_status_budget = compute_job_status_budget(since_previous_run)
        return cls(
            prs=prs,
            project_ci_heads=project_ci_heads,
            job_status_budget=max(job_status_budget - ci_run_started_writes - ci_passed_reserved, 0),
            plan_budget=compute_plan_write_budget(since_previous_run),
            ci_passed_written=discovery.ci_passed_written,
            notes=notes,
        )

    def report_project_ci_results(
        self, client: GitHubClient, *, repo: str, attention: list[tuple[int, str]]
    ) -> None:
        """
        Report `CI passed` for the pull requests with `use project ci`, and fail it for those whose
        project CI result tested too old a main.

        Called once the gated pull requests are reconciled, since it reads the labels and statuses
        that leaves.
        """
        try:
            report_project_ci_passed(
                client,
                repo=repo,
                attention=attention,
                budget=MAX_PROJECT_CI_PASSED_PER_RUN - len(self.ci_passed_written),
            )
        except Exception as e:
            console_print(
                f"[error]Reporting `{CI_PASSED_CONTEXT}` for `{LABEL_USE_PROJECT_CI}` failed: {e}[/]"
            )
            self.notes.append(
                f"reporting `{CI_PASSED_CONTEXT}` for `{LABEL_USE_PROJECT_CI}` failed: {describe_error(e)}"
            )
        try:
            report_ci_up_to_date(
                client, repo=repo, attention=attention, cutoff=find_rebase_cutoff(client, repo)
            )
        except Exception as e:
            console_print(f"[error]Checking that pull requests tested a recent main failed: {e}[/]")
            self.notes.append(f"checking that pull requests tested a recent main failed: {describe_error(e)}")


def read_retained_runs(path: Path | None) -> dict[str, dict[str, Any]]:
    """Read the best-effort record of retained gate-only workflows."""
    if path is None:
        return {}
    try:
        records = json.loads(path.read_text())
    except (OSError, ValueError):
        return {}
    if not isinstance(records, dict):
        return {}
    return {
        key: record
        for key, record in records.items()
        if isinstance(key, str) and key.isdecimal() and isinstance(record, dict)
    }


def write_retained_runs(
    path: Path | None,
    records: dict[str, dict[str, Any]],
    *,
    dry_run: bool,
) -> None:
    """Persist cleanup state independently of Slack delivery."""
    if path is None or dry_run:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(records))
    temporary.replace(path)


def cleanup_retained_runs(
    client: GitHubClient,
    finder: BypassFinder,
    records: dict[str, dict[str, Any]],
    *,
    repo: str,
    now: datetime,
    pull_requests: Sequence[int] = (),
    budget: int = 20,
) -> None:
    """Clean up recorded gate-only runs whose original head is obsolete."""
    if client.dry_run:
        return

    checked = 0

    for key, record in list(records.items()):
        number = record.get("pr_number")
        if type(number) is not int or number <= 0:
            records.pop(key, None)
            continue

        if pull_requests and number not in pull_requests:
            continue

        required = (
            "head_sha",
            "head_repo",
            "head_branch",
            "base_ref",
            "created_at",
        )
        if not all(isinstance(record.get(field), str) and record[field] for field in required):
            records.pop(key, None)
            continue

        if checked >= budget:
            break

        checked += 1

        try:
            pr = client.rest_get(f"repos/{repo}/pulls/{number}")

            if pr["state"] == "open" and pr["head"]["sha"] == record["head_sha"]:
                continue

            if pr["state"] not in ("open", "closed"):
                continue

            if pr["base"]["ref"] != record["base_ref"]:
                continue

            if pr["head"]["ref"] != record["head_branch"]:
                continue

            head_repo = (pr["head"].get("repo") or {}).get("full_name")
            if head_repo != record["head_repo"]:
                continue

            owner = record["head_repo"].split("/", 1)[0]
            branch = record["head_branch"]

            pulls = client.rest_get(
                f"repos/{repo}/pulls?head={quote(owner, safe='')}:{quote(branch, safe='')}"
                "&state=all&per_page=100",
                paginate=True,
            )

            if not any(other["number"] == number for other in pulls):
                continue

            if any(other["number"] != number for other in pulls):
                continue

            path = f"repos/{repo}/actions/runs/{int(key)}"
            raw = client.rest_get(path)

            if raw.get("run_attempt") != 1:
                records.pop(key, None)
                continue

            run = parse_workflow_run(raw)

            if (
                run.id != int(key)
                or run.workflow_file != CI_WORKFLOW_FILE
                or run.event != "pull_request"
                or run.status != "completed"
                or run.conclusion == "action_required"
                or run.head_sha != record["head_sha"]
                or run.head_repo != record["head_repo"]
                or run.head_branch != record["head_branch"]
                or run.created_at.isoformat() != record["created_at"]
            ):
                continue

            if finder._commit_changes_workflows(run, record["base_ref"]) is not False:
                continue

            if not is_gated_skip_run(client.get_run_jobs(repo, run.id), now):
                continue

            # Recheck the PR and workflow immediately before deletion.
            live_pr = client.rest_get(f"repos/{repo}/pulls/{number}")

            if (
                live_pr["state"] != pr["state"]
                or live_pr["head"]["sha"] != pr["head"]["sha"]
                or live_pr["base"]["ref"] != record["base_ref"]
            ):
                continue

            live = client.rest_get(path)

            if (
                live.get("id") != run.id
                or live.get("run_attempt") != 1
                or live.get("status") != "completed"
                or live.get("head_sha") != run.head_sha
                or live.get("conclusion") != run.conclusion
            ):
                continue

            client.delete_run(number, run.id)
            records.pop(key, None)

        except (GitHubError, KeyError, TypeError, ValueError) as error:
            console_print(f"[warning]#{number}: retained workflow {key} cleanup deferred: {error}[/]")

        finally:
            # Rotate checked records so the budget does not starve later entries.
            if key in records:
                records[key] = records.pop(key)


def run_reconcile(
    client: GitHubClient,
    config: GateConfig,
    *,
    now: datetime,
    run_url: str,
    output_file: Path,
    workflows_dir: Path,
    reported_file: Path | None = None,
    retained_runs_file: Path | None = None,
    draft_changes_file: Path | None = None,
    channel: str = "internal-airflow-ci-cd",
    default_branch: str = "main",
    pull_requests: Sequence[int] = (),
) -> bool:
    """
    Reconcile the gated pull requests once; return whether there are items for Slack.

    :param config: the gate configuration of the default branch's checkout.
    :param workflows_dir: ``.github/workflows`` of a checkout of the default branch, whose
        triggers decide which recorded runs were legitimate.
    :param reported_file: the items of the previous run, replaced by this run's. Items in it are
        left out of the Slack message, so an item that persists is posted once. A dry run reads it
        but leaves it unchanged, and a targeted run, which sees only some pull requests, adds its new
        items to it.
    :param retained_runs_file: persistent state for retained gate-only workflow runs.
    :param draft_changes_file: where the draft state changes for the draft-state job are written,
        as a JSON list; always written, empty when there are none.
    :param pull_requests: makes this a targeted run, which reconciles only these, see
        ``read_targeted_pull_requests`` and ``observe_for_targeted_run``. Without them it is a
        scheduled run, which reconciles every gated pull request and also does ``ScheduledWork``.
    """
    repo = client.repo
    retained_runs = read_retained_runs(retained_runs_file)
    unknown: list[tuple[int, str]] = []
    attention: list[tuple[int, str]] = []
    draft_changes: list[DraftChange] = []
    configs = BaseGateConfigs(client, repo=repo, default_branch=default_branch, default_config=config)
    read_jobs: ReadJobs = {}
    targeted = bool(pull_requests)
    scheduled: ScheduledWork | None = None
    project_ci_heads: set[str] | None = None
    same_head_others: list[PullRequestSnapshot] = []
    if targeted:
        prs, same_head_others = read_targeted_pull_requests(
            client, configs, pull_requests, repo=repo, unknown=unknown
        )
        job_status_budget = 0
        initial_plan_budget = MAX_PLAN_WRITES_PER_RUN
    else:
        scheduled = ScheduledWork.label_and_report(
            client, configs, repo=repo, now=now, run_url=run_url, unknown=unknown
        )
        prs = scheduled.prs
        job_status_budget = scheduled.job_status_budget
        initial_plan_budget = scheduled.plan_budget
        project_ci_heads = scheduled.project_ci_heads
    job_reporter = JobStatusReporter(
        client,
        repo=repo,
        budget=job_status_budget,
        alert_delays_as_of=None if targeted else now,
        read_jobs=read_jobs,
    )
    observations = fetch_fork_observations(client, prs)

    def is_gated_base(base_ref: str) -> bool:
        # A base branch whose configuration cannot be read is treated as gated.
        try:
            return configs.get(base_ref) is not None
        except (GitHubError, ValueError):
            return True

    bypass_finder = BypassFinder(
        client,
        repo=repo,
        now=now,
        base_triggers=load_workflow_triggers(workflows_dir),
        is_gated_base=is_gated_base,
    )
    previous_job_status_failure_runs = read_job_status_failure_runs(reported_file)
    job_status_failure_runs: dict[int, int] = {}
    shared_heads = find_heads_shared_across_bases([*prs, *same_head_others])
    gate_change_finder = GateChangeFinder(client, repo=repo)
    stale_base_finder = StaleBaseFinder(client, repo)
    plan_budget = initial_plan_budget
    limited_plans: list[int] = []
    maintainer_turn_waits: list[MaintainerTurnWait] = []
    unread_pull_requests = 0
    read_rebase_cutoff = functools.cache(functools.partial(find_rebase_cutoff, client, repo))
    for listed in prs:
        try:
            pr = listed if listed.comments_cursor is None else find_state_comment(client, repo, listed)
            if pr.head_status_unread:
                pr = read_head_status(client, repo, pr)
            fork = observations.get(pr.number, ForkObservation())
            # Read on every run, not only until the workflow is first seen enabled: it can be
            # disabled later, and a pull request waiting for a push would then wait forever.
            if pr.head_repo and fork.suite_status is None and fork.error is None:
                try:
                    fork = ForkObservation(workflow_state=fetch_workflow_state(client, pr.head_repo))
                except GitHubError as e:
                    fork = ForkObservation(error=f"fork {pr.head_repo} is not readable: {describe_error(e)}")
            if targeted:
                targeted_fork = observe_for_targeted_run(client, pr, fork)
                if targeted_fork is None:
                    continue
                fork = targeted_fork
            jobs_reported = None
            if config.job_statuses:
                # Job statuses are informational; failing to post them must not keep the pull request
                # from being reconciled, such as a `CI passed` that no longer holds being revoked.
                try:
                    jobs_reported = job_reporter.report(pr, fork)
                except Exception as e:
                    failure_runs = previous_job_status_failure_runs.get(pr.number, 0) + 1
                    job_status_failure_runs[pr.number] = failure_runs
                    console_print(
                        f"[warning]#{pr.number}: reporting job statuses failed ({failure_runs} runs in a "
                        f"row): {type(e).__name__}: {e}[/]"
                    )
                    if failure_runs >= JOB_STATUS_FAILURE_RUNS_BEFORE_ALERT:
                        unknown.append((pr.number, JOB_STATUSES_FAILED_REASON))

            base_config = configs.get(pr.base_ref)
            if base_config is not None:
                pr = mark_older_pilot_pull_request(pr, base_config, repo=repo, now=now)
            # One listing serves both gate protection and the CI-defining files check.
            list_files = functools.cache(functools.partial(list_pull_request_files, client, repo, pr))
            plan = classify(
                pr,
                fork,
                config=base_config,
                now=now,
                repo=repo,
                find_bypass_run=functools.partial(bypass_finder.find, pr),
                changes_ci_files=functools.partial(has_ci_change, list_files),
                list_ci_files=functools.partial(find_ci_files, list_files),
                compare_base=functools.partial(
                    compare_with_base,
                    client,
                    repo,
                    pr,
                    find_tested_merge=functools.partial(read_tested_merge, client, pr, fork, read_jobs),
                ),
                find_stale_base=stale_base_finder.find_reason,
                jobs_reported=jobs_reported,
                head_shared_across_bases=pr.head_sha in shared_heads,
                find_gate_change=functools.partial(gate_change_finder.find, pr, list_files),
                find_failed_jobs=functools.partial(read_failed_jobs, client, pr, fork, read_jobs),
                verify_head_repo_unavailable=functools.partial(
                    check_head_repo_unavailable, client, repo, pr.number
                ),
                job_counts=find_job_counts(fork, read_jobs, jobs_reported),
            )
            # A revocation to `pending` always goes through: it is idempotent and must not depend on
            # `report_project_ci_passed` succeeding later in this run.
            if (
                plan.ci_passed
                and plan.ci_passed[0] == "success"
                and (
                    pr.head_sha in (project_ci_heads or ())
                    or project_ci_heads is None
                    or not is_unchanged_without_project_ci(client, repo, pr)
                )
            ):
                plan.ci_passed = None
            # Such a status belongs to a pull request whose CI runs in apache/airflow, which a targeted
            # run does not read, and the next scheduled run would write it back.
            if targeted and is_project_ci_passed_description(pr.ci_passed_description):
                plan.ci_passed = None

            # A newly authorized PR gets project CI from the original gated run. The lookup
            # checks the latest run's attempt, so the next reconciliation does not request it again.
            release_run = None
            if (
                plan.state == ForkState.RELEASED
                and LABEL_USE_PROJECT_CI in pr.labels
                and LABEL_FORK_CI_REQUIRED in pr.labels
            ):
                live = client.rest_get(f"repos/{repo}/pulls/{pr.number}")
                if live["head"]["sha"] != pr.head_sha:
                    raise PullRequestChangedError("head changed before the project CI rerun")
                if live["base"]["ref"] != pr.base_ref:
                    raise PullRequestChangedError("base changed before the project CI rerun")
                if LABEL_USE_PROJECT_CI not in {label["name"] for label in live["labels"]}:
                    raise PullRequestChangedError("use project ci was removed before the rerun")
                authorized_at = project_ci_authorized_at(
                    client,
                    repo,
                    pr.number,
                    author_login=pr.author_login,
                    author_association=pr.author_association,
                )
                if authorized_at is not None:
                    release_run = bypass_finder.find_latest_gated_run(pr, defer_active=True)
                    if (
                        release_run is not None
                        and release_run.conclusion == "action_required"
                        and release_run.created_at >= authorized_at
                    ):
                        raise PullRequestChangedError(
                            "held workflow was created at or after project CI authorization"
                        )
                    if release_run is not None and pr.base_ref == "main":
                        cutoff = read_rebase_cutoff()
                        if cutoff is not None and release_run.created_at < _parse_time(cutoff.instant):
                            stale = stale_ci_passed_description(cutoff.reason)
                            # A limited plan keeps `fork ci required`, so later runs come here again.
                            if (pr.ci_passed_state, pr.ci_passed_description) != ("failure", stale):
                                plan.ci_passed = ("failure", CI_PASSED_STALE_DOCS_URL, stale)
                            plan.attention.append(
                                f"Workflow run {release_run.id} tested an outdated main; "
                                "a rebase is required before project CI"
                            )
                            release_run = None
                else:
                    # Discard the release plan: an unauthorized label must
                    # not release the fork CI gate or change the draft state.
                    client.remove_label(pr.number, LABEL_USE_PROJECT_CI)
                    client.create_comment(
                        pr.number,
                        unauthorized_project_ci_label_comment(),
                    )
                    plan_budget -= 2
                    attention.append((pr.number, "Removed unauthorized `use project ci` label"))
                    continue

            # Starting project CI is a write too, and waits with the release it belongs to.
            limited = limit_plan(plan, plan_budget - (release_run is not None))
            is_limited = limited is not plan
            if is_limited:
                limited_plans.append(pr.number)
                plan = limited
                release_run = None
            plan_budget -= count_plan_writes(plan) + (release_run is not None)
            draft_change = apply_plan(
                client,
                pr,
                plan,
                rerun_run_id=(
                    release_run.id
                    if release_run is not None and release_run.conclusion != "action_required"
                    else None
                ),
                approve_run_id=(
                    release_run.id
                    if release_run is not None and release_run.conclusion == "action_required"
                    else None
                ),
            )
            if draft_change is not None:
                draft_changes.append(draft_change)
            refused_run = release_run if plan.rerun_refused else None
            if plan.rerun_refused:
                release_run = None
            # The fork's result is in the `Fork CI / Tests (AMD)` status; the gated run's skipped
            # checks, and the cancelled ones of a run a newer push cancelled, only clutter the pull
            # request. Runs with any project CI work stay for the tampering check. A release left for a
            # later run still needs the gated run it re-runs.
            if plan.state != ForkState.GATE_BYPASSED and not (
                is_limited and plan.state == ForkState.RELEASED
            ):
                gated_runs = bypass_finder.find_gated_runs(pr)
                if plan.state == ForkState.RELEASED and release_run is None:
                    original = refused_run or bypass_finder.find_latest_gated_run(pr)
                    if (
                        original is not None
                        and original.conclusion != "action_required"
                        and all(run.id != original.id for run in gated_runs)
                    ):
                        gated_runs.append(original)
                # Keep the newest original gated run of this head until release. Historical
                # gate-only runs are still removed to avoid cluttering the check list.
                retained = (
                    max(
                        (
                            run
                            for run in gated_runs
                            if run.head_sha == pr.head_sha
                            # Only a first attempt can be re-run on release.
                            and run.run_attempt == 1
                            and is_gated_skip_run(bypass_finder._get_jobs(run), now)
                        ),
                        key=lambda run: (run.created_at, run.id),
                        default=None,
                    )
                    if plan.state != ForkState.RELEASED
                    else release_run
                )
                if (
                    retained_runs_file is not None
                    and retained is not None
                    and plan.state != ForkState.RELEASED
                    and retained.run_attempt == 1
                    and retained.status == "completed"
                    and retained.head_sha == pr.head_sha
                    and retained.created_at >= pr.created_at
                    and (pr.last_base_change_at is None or retained.created_at >= pr.last_base_change_at)
                    and retained.conclusion != "action_required"
                    and pr.head_repo
                ):
                    retained_runs[str(retained.id)] = {
                        "pr_number": pr.number,
                        "head_sha": retained.head_sha,
                        "head_repo": retained.head_repo,
                        "head_branch": retained.head_branch,
                        "base_ref": pr.base_ref,
                        "created_at": retained.created_at.isoformat(),
                    }

                for run in gated_runs:
                    if retained is not None and run.id == retained.id:
                        continue

                    # The cached run may have been rerun since discovery.
                    # Deleting it would delete every attempt.
                    try:
                        live_run = client.rest_get(f"repos/{repo}/actions/runs/{run.id}")
                    except GitHubError as error:
                        if error.http_status in (404, 410):
                            continue
                        raise
                    if (
                        live_run.get("run_attempt") != run.run_attempt
                        or live_run.get("status") != "completed"
                        or live_run.get("head_sha") != run.head_sha
                    ):
                        continue

                    client.delete_run(pr.number, run.id)
                    retained_runs.pop(str(run.id), None)
            unknown.extend((pr.number, reason) for reason in plan.unknown)
            attention.extend((pr.number, item) for item in plan.attention)
            if wait := find_maintainer_turn_wait(pr, plan):
                maintainer_turn_waits.append(wait)
        except PullRequestChangedError as e:
            unread_pull_requests += 1
            console_print(f"[info]#{listed.number}: {e}; checked again on the next run[/]")
        except Exception as e:
            unread_pull_requests += 1
            console_print(f"[error]#{listed.number}: {e}[/]")
            unknown.append((listed.number, f"{type(e).__name__}: {e}"))

    notes = [bypass_finder.incomplete] if bypass_finder.incomplete else []
    if stale_base_finder.error is not None:
        notes.append(
            f"checking that fork CI tested a recent main failed: {describe_error(stale_base_finder.error)}"
        )
    if scheduled is not None:
        scheduled.report_project_ci_results(client, repo=repo, attention=attention)
        notes.extend(scheduled.notes)
    attention.extend(bypass_finder.ambiguous)
    attention.extend(job_reporter.delayed)
    if limited_plans:
        console_print(
            f"[info]Changes of {len(limited_plans)} pull requests other than a withheld `{CI_PASSED_CONTEXT}` "
            f"left for the next run, after a budget of {initial_plan_budget} writes: {limited_plans}[/]"
        )
    if job_reporter.deferred:
        console_print(
            f"[info]Job statuses of {len(job_reporter.deferred)} pull requests left for the next run, "
            f"after a budget of {job_status_budget} writes: {job_reporter.deferred}[/]"
        )
    # The full list for the run log; Slack may show only part of a very long one.
    for number, reason in [*unknown, *attention]:
        console_print(f"[warning]#{number}: {reason}[/]")
    if retained_runs_file is not None:
        cleanup_retained_runs(
            client,
            bypass_finder,
            retained_runs,
            repo=repo,
            now=now,
            pull_requests=pull_requests,
        )
        write_retained_runs(
            retained_runs_file,
            retained_runs,
            dry_run=client.dry_run,
        )

    console_print(f"[info]Reconciled {len(prs)} pull requests; GitHub calls: {dict(client.calls)}[/]")
    log_rate_limits(client)
    previous_rate_limited_runs = read_run_count(reported_file, "rate_limited_runs")
    rate_limited_runs = (previous_rate_limited_runs or 0) + 1 if client.rate_limited else 0
    if client.rate_limited and (
        previous_rate_limited_runs is None or rate_limited_runs >= RATE_LIMITED_RUNS_BEFORE_ALERT
    ):
        notes.append(RATE_LIMITED_NOTE)
    if draft_changes_file is not None:
        draft_changes_file.write_text(json.dumps([asdict(change) for change in draft_changes]))
    # Only a scheduled run sees every gated pull request. The day is recorded only when the record is
    # saved, which the workflow does once Slack has the message, so a failed post is retried.
    today = now.date().isoformat()
    digest_due = (
        scheduled is not None
        and reported_file is not None
        and now.hour >= MAINTAINER_TURN_DIGEST_HOUR
        and (not unread_pull_requests or now.hour >= MAINTAINER_TURN_DIGEST_LATEST_HOUR)
        and read_digest_date(reported_file) != today
    )
    waiting, waiting_more = (
        build_maintainer_turn_digest(maintainer_turn_waits, now=now) if digest_due else ([], 0)
    )
    if digest_due and unread_pull_requests:
        console_print(
            f"[warning]The maintainer turn digest leaves out {unread_pull_requests} pull requests "
            "this run could not read[/]"
        )
    if reported_file is not None:
        unknown, attention, notes = drop_reported(
            reported_file,
            unknown=unknown,
            attention=attention,
            notes=notes,
            record=not client.dry_run,
            targeted=targeted,
            rate_limited_runs=rate_limited_runs,
            job_status_failure_runs=job_status_failure_runs,
            digest_date=today if digest_due else None,
        )
    has_alerts = bool(unknown or attention or notes or waiting)
    if has_alerts:
        payload = build_slack_payload(
            unknown=unknown,
            attention=attention,
            notes=notes,
            waiting=waiting,
            waiting_more=waiting_more,
            waiting_unread=unread_pull_requests if waiting else 0,
            repo=repo,
            run_url=run_url,
            channel=channel,
        )
        output_file.write_text(json.dumps(payload, indent=2))
    return has_alerts

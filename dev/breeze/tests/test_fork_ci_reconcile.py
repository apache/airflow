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

import base64
import contextlib
import dataclasses
import json
import math
import os
import re
import shutil
import subprocess
import sys
import textwrap
from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone
from typing import Any
from unittest import mock
from urllib.parse import quote

import pytest
import yaml
from click.testing import CliRunner

from airflow_breeze.commands.ci_commands import fork_ci_reconcile
from airflow_breeze.utils.fork_ci_gate import GateConfig
from airflow_breeze.utils.fork_ci_github import GitHubClient, GitHubError
from airflow_breeze.utils.fork_ci_messages import (
    CANCELLED_JOBS_CONTEXT,
    CI_FILE_PATH_MAX_LENGTH,
    CI_PASSED_CHANGES_CI_DESCRIPTION,
    CI_PASSED_CONTEXT,
    CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTION,
    CI_PASSED_PROJECT_DESCRIPTION,
    CI_PASSED_STALE_DOCS_URL,
    CI_PASSED_WAITING_FORK_CI_DESCRIPTION,
    CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
    CI_RUN_STARTED_CONTEXT,
    CI_RUN_STARTED_DESCRIPTION,
    CI_RUN_STARTED_PROJECT_DESCRIPTION,
    JOB_STATUS_CONTEXT_PREFIX,
    MAX_BEHIND_COMMITS,
    STALE_JOB_STATUS,
    STATUS_CONTEXT,
    STATUS_STATES,
    TURNS,
    WHY_FORK_CI,
    BaseCheck,
    FailedJob,
    JobCounts,
    Marker,
    parse_marker,
    render_marker,
    stale_ci_passed_description,
    status_description,
)
from airflow_breeze.utils.fork_ci_reconcile import (
    DIGEST_DATE_KEY,
    GATE_PROTECTED_PATHS,
    GITHUB_ACTIONS_APP_ID,
    JOB_STATUS_FAILURE_RUNS_BEFORE_ALERT,
    JOB_STATUSES_FAILED_REASON,
    MAINTAINER_TURN_DIGEST_MAX_ITEMS,
    MAX_CI_RUN_STARTED_PER_RUN,
    MAX_JOB_STATUS_BUDGET_INTERVAL,
    MAX_PROJECT_CI_PASSED_PER_RUN,
    MONITOR_INTERVAL,
    NOT_STARTED_RUN_STATUSES,
    RATE_LIMITED_NOTE,
    RATE_LIMITED_RUNS_BEFORE_ALERT,
    STALE_BEHIND_REASON,
    UP_TO_DATE_QUERY,
    BaseGateConfigs,
    BypassFinder,
    DraftChange,
    ForkObservation,
    ForkRunMerge,
    ForkState,
    GateChangeFinder,
    HeadCommit,
    JobStatusReporter,
    MaintainerTurnWait,
    MainUnreadableError,
    PassedRun,
    Plan,
    Projection,
    PullRequestChangedError,
    PullRequestSnapshot,
    RebaseCutoff,
    StaleBaseFinder,
    _is_bot,
    apply_plan,
    build_job_statuses,
    build_maintainer_turn_digest,
    build_slack_payload,
    changes_ci_definition,
    check_head_repo_unavailable,
    classify,
    compare_with_base,
    compute_job_status_budget,
    compute_plan_write_budget,
    compute_projection,
    count_jobs,
    count_plan_writes,
    decide_up_to_date_status,
    describe_error,
    discover_by_search,
    drop_reported,
    fetch_fork_observations,
    fetch_open_pull_requests,
    fetch_workflow_state,
    find_ci_files,
    find_ci_run_since,
    find_failed_jobs,
    find_heads_shared_across_bases,
    find_job_counts,
    find_maintainer_turn_wait,
    find_passed_run,
    find_project_ci_label_heads,
    find_project_ci_passed_url,
    find_project_ci_run_url,
    find_rebase_cutoff,
    find_state_comment,
    find_tested_merge,
    find_time_since_previous_monitor_run,
    find_unindexed_pull_requests,
    has_ci_change,
    is_cancelled_gate_run,
    is_gated_skip_run,
    is_own_pilot_change,
    jobs_show_project_ci,
    limit_plan,
    list_pull_request_files,
    load_workflow_triggers,
    log_rate_limits,
    mark_older_pilot_pull_request,
    parse_pull_request,
    parse_workflow_run,
    read_ci_run_at,
    read_failed_jobs,
    read_head_status,
    read_job_status_failure_runs,
    read_passed_run,
    read_project_ci_passed_url,
    read_project_ci_run_url,
    read_tested_merge,
    report_ci_up_to_date,
    report_project_ci_passed,
    report_project_ci_runs_started,
    run_reconcile,
    search_discovery_candidates,
    stale_floor_reason,
    status_state,
)
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH

REPO = "apache/airflow"
NOW = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)
CREATED = datetime(2026, 11, 1, tzinfo=UTC)
JOINED = CREATED + timedelta(days=2)
CONFIG = GateConfig(enabled=True, enabled_since=datetime(2026, 10, 1, tzinfo=UTC), close_after_days=7)
RUN_URL = "https://github.com/someone/airflow/actions/runs/1"
# A `CI passed` success the reconciler wrote for a green fork run.
FORK_CI_PASSED_DESCRIPTION = "Fork CI passed; base main@0123456789 was 3 commits behind, no overlap"
PROJECT_RUN_URL = "https://github.com/apache/airflow/actions/runs/2"
PROJECT_PASSED_URL = "https://github.com/apache/airflow/actions/runs/5"
GREEN = ForkObservation(suite_status="COMPLETED", suite_conclusion="SUCCESS", run_url=RUN_URL)
MERGE_BASE = "def4567890aa"
CURRENT_BASE = BaseCheck(MERGE_BASE, 3)


def _pr(**overrides) -> PullRequestSnapshot:
    values = {
        "number": 42,
        "node_id": "PR_node",
        "is_draft": True,
        "labels": ("fork ci required",),
        "author_login": "someone",
        "author_association": "CONTRIBUTOR",
        "created_at": CREATED,
        "head_sha": "abc123",
        "head_repo": "someone/airflow",
        "base_ref": "main",
        "head_ref": "my-change",
        "last_draft_actor": "github-actions",
    }
    values.update(overrides)
    return PullRequestSnapshot(**values)


def _marker(state: str, *, days_ago: float = 0, sha: str = "abc123", gate_checked: bool = False) -> Marker:
    return Marker(state=state, sha=sha, since=NOW - timedelta(days=days_ago), gate_checked=gate_checked)


def test_find_ci_files():
    files = [
        {"filename": "airflow-core/x.py"},
        {"filename": "docs/ci.md", "previous_filename": ".github/workflows/ci.yml"},
        {"filename": ".github/workflows/ci.yml"},
    ]

    assert find_ci_files(lambda: files) == [".github/workflows/ci.yml"]


CI_PATHS = [f".github/workflows/w{i}.yml" for i in range(12)]


@pytest.mark.parametrize(
    ("marker", "listings", "files", "more"),
    [
        pytest.param(None, 1, tuple(CI_PATHS[:10]), 2, id="lists-and-records"),
        pytest.param(
            dataclasses.replace(_marker("needs_project_ci"), changes_ci=True, ci_files=(".github/a.yml",)),
            0,
            (".github/a.yml",),
            0,
            id="recorded",
        ),
        pytest.param(
            dataclasses.replace(_marker("needs_project_ci"), changes_ci=True),
            1,
            tuple(CI_PATHS[:10]),
            2,
            id="recorded-before",
        ),
    ],
)
def test_needs_project_ci_records_the_ci_files_once(marker, listings, files, more):
    calls: list[str] = []

    def list_ci_files():
        calls.append("list")
        return CI_PATHS

    plan = classify(
        _pr(marker=marker),
        ForkObservation(),
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: True,
        list_ci_files=list_ci_files,
    )

    recorded = parse_marker(plan.marker_comment)
    assert (recorded.ci_files, recorded.ci_files_more) == (files, more)
    assert len(calls) == listings
    assert f"- `{files[0]}`" in plan.marker_comment


def test_needs_project_ci_records_a_long_path_cut_to_its_end():
    long_path = ".github/" + "d/" * 2000 + "ci-amd.yml"

    plan = classify(
        _pr(),
        ForkObservation(),
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: True,
        list_ci_files=lambda: [long_path],
    )

    assert parse_marker(plan.marker_comment).ci_files == (
        "..." + long_path[-(CI_FILE_PATH_MAX_LENGTH - 3) :],
    )
    assert len(plan.marker_comment) < 2 * CI_FILE_PATH_MAX_LENGTH + 5000


def test_needs_project_ci_for_a_shared_head_lists_no_files():
    def list_ci_files():
        raise AssertionError("not listed")

    plan = classify(
        _pr(),
        ForkObservation(),
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        list_ci_files=list_ci_files,
        head_shared_across_bases=True,
    )

    assert parse_marker(plan.marker_comment).ci_files is None


def _classify(
    pr,
    fork=None,
    *,
    bypass_run=None,
    changes_ci_files=False,
    config=CONFIG,
    base=CURRENT_BASE,
    head_shared_across_bases=False,
    gate_change=None,
    verify_head_repo_unavailable=lambda: False,
):
    find_bypass = mock.Mock(return_value=bypass_run)
    changes = mock.Mock(return_value=changes_ci_files)
    plan = classify(
        pr,
        fork or ForkObservation(),
        config=config,
        now=NOW,
        repo=REPO,
        find_bypass_run=find_bypass,
        changes_ci_files=changes,
        compare_base=mock.Mock(return_value=base),
        head_shared_across_bases=head_shared_across_bases,
        find_gate_change=lambda: gate_change,
        verify_head_repo_unavailable=verify_head_repo_unavailable,
    )
    return plan, find_bypass, changes


@pytest.mark.parametrize(
    ("fork", "marker", "expected_state", "expected_status"),
    [
        pytest.param(
            ForkObservation(workflow_state="disabled_fork"),
            None,
            ForkState.SETUP_REQUIRED,
            "error",
            id="workflow-disabled",
        ),
        pytest.param(
            ForkObservation(workflow_state="missing"),
            None,
            ForkState.SETUP_REQUIRED,
            "error",
            id="workflow-missing",
        ),
        pytest.param(
            ForkObservation(workflow_state="active"),
            None,
            ForkState.AWAITING_PUSH,
            "pending",
            id="enabled-no-run",
        ),
        pytest.param(
            ForkObservation(workflow_state="active"),
            _marker("awaiting_push"),
            ForkState.AWAITING_PUSH,
            "pending",
            id="still-awaiting",
        ),
        pytest.param(
            ForkObservation(workflow_state="disabled_inactivity"),
            None,
            ForkState.SETUP_REQUIRED,
            "error",
            id="workflow-disabled-for-inactivity",
        ),
        pytest.param(
            ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL),
            None,
            ForkState.RUNNING,
            "pending",
            id="running",
        ),
        pytest.param(
            ForkObservation(suite_status="COMPLETED", suite_conclusion="FAILURE", run_url=RUN_URL),
            None,
            ForkState.FAILED,
            "failure",
            id="failed",
        ),
        pytest.param(
            ForkObservation(suite_status="COMPLETED", suite_conclusion="CANCELLED", run_url=RUN_URL),
            None,
            ForkState.FAILED,
            "failure",
            id="cancelled",
        ),
        pytest.param(GREEN, None, ForkState.GREEN, "success", id="green"),
    ],
)
def test_state_table(fork, marker, expected_state, expected_status):
    plan, _, _ = _classify(_pr(marker=marker), fork)

    assert plan.state == expected_state
    assert plan.status is not None
    assert plan.status[0] == expected_status
    assert plan.status[1] == (
        fork.run_url or "https://github.com/someone/airflow/actions/workflows/ci-amd.yml"
    )
    assert f'"state": "{expected_state.value}"' in plan.marker_comment
    assert not plan.close
    assert not plan.unknown


def test_setup_required_comment_gives_the_command():
    plan, _, _ = _classify(_pr(), ForkObservation(workflow_state="disabled_fork"))

    assert "gh workflow enable ci-amd.yml -R someone/airflow" in plan.marker_comment


@pytest.mark.parametrize(
    ("conclusion", "expected_description", "explains_settings"),
    [
        pytest.param(
            "STARTUP_FAILURE",
            "Author's turn: check your fork's Actions settings",
            True,
            id="startup-failure",
        ),
        pytest.param("FAILURE", "Author's turn: fix the failed jobs", False, id="failure"),
    ],
)
def test_a_run_that_could_not_start_points_to_the_fork_settings(
    conclusion, expected_description, explains_settings
):
    fork = ForkObservation(suite_status="COMPLETED", suite_conclusion=conclusion, run_url=RUN_URL)

    plan, _, _ = _classify(_pr(is_draft=False), fork)

    assert plan.state == ForkState.FAILED
    assert plan.draft is None
    assert plan.status == ("failure", RUN_URL, expected_description)
    assert f"**{expected_description}**" in plan.marker_comment
    assert ("GitHub could not start the `Tests (AMD)` run" in plan.marker_comment) is explains_settings
    assert ("Settings > Actions > General" in plan.marker_comment) is explains_settings
    assert '"state": "failed"' in plan.marker_comment


@pytest.mark.parametrize(
    ("fork", "draft"),
    [
        pytest.param(ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL), None, id="running"),
        pytest.param(
            ForkObservation(suite_status="COMPLETED", suite_conclusion="FAILURE", run_url=RUN_URL),
            None,
            id="failed",
        ),
        pytest.param(ForkObservation(workflow_state="disabled_fork"), True, id="setup-required"),
    ],
)
def test_non_green_removes_review_label_and_drafts_only_without_a_fork_run(fork, draft):
    pr = _pr(is_draft=False, labels=("fork ci required", "ready for maintainer review"))

    plan, _, _ = _classify(pr, fork)

    assert plan.draft is draft
    assert plan.remove_labels == ["ready for maintainer review"]


@pytest.mark.parametrize(
    ("state", "author_draft", "expected"),
    [
        pytest.param(
            ForkState.SETUP_REQUIRED,
            False,
            Projection(draft=True, ready_for_review=False, needs_project_ci=False),
            id="setup-required",
        ),
        pytest.param(
            ForkState.AWAITING_PUSH,
            False,
            Projection(draft=True, ready_for_review=False, needs_project_ci=False),
            id="awaiting-push",
        ),
        pytest.param(
            ForkState.FAILED,
            False,
            Projection(draft=None, ready_for_review=False, needs_project_ci=False),
            id="failed",
        ),
        pytest.param(
            ForkState.FAILED,
            True,
            Projection(draft=None, ready_for_review=False, needs_project_ci=False),
            id="failed-author-draft",
        ),
        pytest.param(
            ForkState.RUNNING,
            False,
            Projection(draft=None, ready_for_review=False, needs_project_ci=False),
            id="running",
        ),
        pytest.param(
            ForkState.GREEN,
            False,
            Projection(draft=False, ready_for_review=True, needs_project_ci=False),
            id="green",
        ),
        pytest.param(
            ForkState.GREEN,
            True,
            Projection(draft=None, ready_for_review=False, needs_project_ci=False),
            id="green-author-draft",
        ),
        pytest.param(
            ForkState.NEEDS_PROJECT_CI,
            False,
            Projection(draft=False, ready_for_review=False, needs_project_ci=True),
            id="needs-project-ci",
        ),
        pytest.param(
            ForkState.NEEDS_PROJECT_CI,
            True,
            Projection(draft=None, ready_for_review=False, needs_project_ci=False),
            id="needs-project-ci-author-draft",
        ),
        pytest.param(
            ForkState.RELEASED,
            False,
            Projection(draft=False, ready_for_review=None, needs_project_ci=False),
            id="released",
        ),
        pytest.param(
            ForkState.RELEASED,
            True,
            Projection(draft=None, ready_for_review=None, needs_project_ci=False),
            id="released-author-draft",
        ),
        pytest.param(
            ForkState.UNGATED,
            False,
            Projection(draft=False, ready_for_review=None, needs_project_ci=False),
            id="ungated",
        ),
        pytest.param(
            ForkState.CLOSED,
            False,
            Projection(draft=None, ready_for_review=False, needs_project_ci=False),
            id="closed",
        ),
        pytest.param(
            ForkState.GATE_BYPASSED,
            False,
            Projection(draft=None, ready_for_review=False, needs_project_ci=False),
            id="gate-bypassed",
        ),
        pytest.param(
            ForkState.GATE_MODIFIED,
            False,
            Projection(draft=None, ready_for_review=False, needs_project_ci=False),
            id="gate-modified",
        ),
    ],
)
def test_projection_table(state, author_draft, expected):
    assert compute_projection(state, author_draft=author_draft) == expected


def test_green_undrafts_what_the_bot_drafted():
    plan, _, _ = _classify(_pr(last_draft_actor="github-actions"), GREEN)

    assert plan.draft is False
    assert plan.add_labels == ["ready for maintainer review"]


@pytest.mark.parametrize(
    "last_draft_actor",
    [
        pytest.param("someone", id="drafted-by-author"),
        pytest.param(None, id="opened-as-draft"),
    ],
)
def test_green_keeps_an_author_draft_out_of_the_review_queue(last_draft_actor):
    pr = _pr(last_draft_actor=last_draft_actor, labels=("fork ci required", "ready for maintainer review"))

    plan, _, _ = _classify(pr, GREEN)

    assert plan.draft is None
    assert plan.add_labels == []
    assert plan.remove_labels == ["ready for maintainer review"]
    assert "**Author's turn: mark it ready for review**" in plan.marker_comment
    assert plan.status == ("success", RUN_URL, "Author's turn: mark it ready for review")


def test_green_labels_a_ready_pull_request():
    plan, _, _ = _classify(_pr(is_draft=False), GREEN)

    assert plan.draft is None
    assert plan.add_labels == ["ready for maintainer review"]


NEEDS_PROJECT_CI_STATUS = (
    "pending",
    "https://github.com/apache/airflow/pull/42/files",
    "Maintainers' turn: review and add `use project ci`",
)
CHANGES_CI_PASSED = (
    "failure",
    "https://github.com/apache/airflow/pull/42/files",
    CI_PASSED_CHANGES_CI_DESCRIPTION,
)
NEEDS_PROJECT_CI_PASSED = (
    "failure",
    "https://github.com/apache/airflow/pull/42/files",
    CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTION,
)


@pytest.mark.parametrize(
    ("fork", "marker"),
    [
        pytest.param(ForkObservation(workflow_state="disabled_fork"), None, id="fork-not-set-up"),
        pytest.param(
            ForkObservation(workflow_state="active"),
            _marker("needs_project_ci", days_ago=30, gate_checked=True),
            id="no-fork-run-for-a-month",
        ),
        pytest.param(ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL), None, id="fork-running"),
        pytest.param(
            ForkObservation(suite_status="COMPLETED", suite_conclusion="FAILURE", run_url=RUN_URL),
            None,
            id="fork-failed",
        ),
        pytest.param(GREEN, None, id="fork-green"),
    ],
)
def test_ci_change_needs_project_ci_whatever_the_fork_does(fork, marker):
    pr = _pr(is_draft=False, labels=("fork ci required", "ready for maintainer review"), marker=marker)

    plan, _, changes = _classify(pr, fork, changes_ci_files=True)

    assert plan.state == ForkState.NEEDS_PROJECT_CI
    assert plan.draft is None
    assert plan.add_labels == ["needs project ci"]
    assert plan.remove_labels == ["ready for maintainer review"]
    assert plan.status == NEEDS_PROJECT_CI_STATUS
    assert plan.ci_passed == CHANGES_CI_PASSED
    assert plan.ci_run_started is None
    assert plan.new_comments == []
    assert plan.close is False
    assert plan.attention == []
    assert plan.unknown == []
    assert (
        "This pull request changes CI files, the files that decide which CI jobs run" in plan.marker_comment
    )
    assert "moves it to project CI with the `use project ci` label" in plan.marker_comment
    assert RUN_URL not in plan.marker_comment
    recorded = parse_marker(plan.marker_comment)
    assert (recorded.state, recorded.changes_ci) == ("needs_project_ci", True)
    assert recorded.since == (marker.since if marker else NOW)
    changes.assert_called_once_with()


@pytest.mark.parametrize(
    ("last_draft_actor", "expected_draft", "expected_labels", "expected_text"),
    [
        pytest.param(
            "github-actions[bot]",
            False,
            ["needs project ci"],
            "**Maintainers' turn: review and add `use project ci`**",
            id="bot-draft-undrafted",
        ),
        pytest.param(
            "someone", None, [], "**Author's turn: mark it ready for review**", id="author-draft-kept"
        ),
    ],
)
def test_needs_project_ci_does_not_keep_a_bot_draft(
    last_draft_actor, expected_draft, expected_labels, expected_text
):
    plan, _, _ = _classify(
        _pr(last_draft_actor=last_draft_actor),
        ForkObservation(workflow_state="disabled_fork"),
        changes_ci_files=True,
    )

    assert plan.state == ForkState.NEEDS_PROJECT_CI
    assert plan.draft is expected_draft
    assert plan.add_labels == expected_labels
    assert expected_text in plan.marker_comment


LABELLED = ("fork ci required", "needs project ci")


@pytest.mark.parametrize(
    ("pr_overrides", "fork", "bypass_run", "expected_state"),
    [
        pytest.param(
            {},
            ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL),
            None,
            ForkState.RUNNING,
            id="new-commit-running",
        ),
        pytest.param({}, GREEN, None, ForkState.GREEN, id="green"),
        pytest.param(
            {"labels": (*LABELLED, "use project ci")}, GREEN, None, ForkState.RELEASED, id="released"
        ),
        pytest.param({}, GREEN, PROJECT_RUN_URL, ForkState.GATE_BYPASSED, id="gate-bypassed"),
        pytest.param(
            {"marker": _marker("setup_required", days_ago=7)},
            ForkObservation(workflow_state="disabled_fork"),
            None,
            ForkState.CLOSED,
            id="closed-inactive",
        ),
    ],
)
def test_needs_project_ci_label_is_removed_outside_needs_project_ci(
    pr_overrides, fork, bypass_run, expected_state
):
    plan, _, _ = _classify(_pr(**{"labels": LABELLED, **pr_overrides}), fork, bypass_run=bypass_run)

    assert plan.state == expected_state
    assert "needs project ci" in plan.remove_labels
    assert "needs project ci" not in plan.add_labels


GREEN_STATUS = ("success", RUN_URL, "Maintainers' turn: review")


CI_PASSED = ("success", RUN_URL, "Fork CI passed; base main@def4567890 was 3 commits behind, no overlap")
CI_PASSED_REVOKED = ("pending", RUN_URL, "Fork CI result no longer trusted for this commit")
OVERLAPPING_BASE = BaseCheck(MERGE_BASE, 3, ("a.py",))
REBASE_NEEDED = (
    "pending",
    RUN_URL,
    "Author's turn: rebase and push - the base branch changed 1 of the same files since",
)


@pytest.mark.parametrize(
    ("fork", "changes_ci_files", "base", "ci_passed_before", "expected"),
    [
        pytest.param(GREEN, False, CURRENT_BASE, None, CI_PASSED, id="green-posts-success"),
        pytest.param(GREEN, False, CURRENT_BASE, CI_PASSED, None, id="green-already-posted"),
        pytest.param(GREEN, False, CURRENT_BASE, CI_PASSED_REVOKED, CI_PASSED, id="green-after-revoke"),
        pytest.param(GREEN, True, CURRENT_BASE, None, CHANGES_CI_PASSED, id="needs-project-ci-fails"),
        pytest.param(
            GREEN, True, CURRENT_BASE, CHANGES_CI_PASSED, None, id="needs-project-ci-already-failed"
        ),
        pytest.param(
            GREEN, False, CURRENT_BASE, NEEDS_PROJECT_CI_PASSED, CI_PASSED, id="green-replaces-the-failure"
        ),
        pytest.param(
            ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL),
            False,
            CURRENT_BASE,
            NEEDS_PROJECT_CI_PASSED,
            ("pending", RUN_URL, CI_PASSED_WAITING_FORK_CI_DESCRIPTION),
            id="running-replaces-the-failure",
        ),
        pytest.param(GREEN, False, OVERLAPPING_BASE, None, REBASE_NEEDED, id="old-base-asks-to-rebase"),
        pytest.param(GREEN, False, OVERLAPPING_BASE, CI_PASSED, REBASE_NEEDED, id="old-base-revokes"),
        pytest.param(GREEN, False, OVERLAPPING_BASE, REBASE_NEEDED, None, id="old-base-already-pending"),
        pytest.param(
            GREEN, False, OVERLAPPING_BASE, CI_PASSED_REVOKED, REBASE_NEEDED, id="old-base-after-revoke"
        ),
        pytest.param(GREEN, False, None, None, None, id="base-not-compared-gets-none"),
        pytest.param(GREEN, False, None, CI_PASSED, CI_PASSED_REVOKED, id="base-not-compared-revokes"),
        pytest.param(
            ForkObservation(suite_status="COMPLETED", suite_conclusion="FAILURE", run_url=RUN_URL),
            False,
            CURRENT_BASE,
            CI_PASSED,
            CI_PASSED_REVOKED,
            id="failed-rerun-revokes",
        ),
        pytest.param(
            ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL),
            False,
            CURRENT_BASE,
            None,
            None,
            id="running-gets-none",
        ),
    ],
)
def test_ci_passed_reports_trusted_green_on_a_current_base_only(
    fork, changes_ci_files, base, ci_passed_before, expected
):
    state, _, description = ci_passed_before or (None, None, None)
    plan, _, _ = _classify(
        _pr(ci_passed_state=state, ci_passed_description=description),
        fork,
        changes_ci_files=changes_ci_files,
        base=base,
    )

    assert plan.ci_passed == expected


UNREADABLE = object()
STALE_REBASE_NEEDED = ("pending", RUN_URL, f"Author's turn: rebase and push - {STALE_BEHIND_REASON}")


@pytest.mark.parametrize(
    ("base_ref", "stale", "ci_passed_before", "expected"),
    [
        pytest.param(
            "main",
            STALE_BEHIND_REASON,
            CI_PASSED,
            STALE_REBASE_NEEDED,
            id="main-moved-on-revokes",
        ),
        pytest.param("main", None, CI_PASSED, None, id="still-current-keeps"),
        pytest.param("v3-4-test", STALE_BEHIND_REASON, CI_PASSED, None, id="other-base"),
        pytest.param("main", UNREADABLE, CI_PASSED, None, id="main-unreadable-keeps-success"),
        pytest.param("main", UNREADABLE, STALE_REBASE_NEEDED, None, id="main-unreadable-keeps-rebase"),
        pytest.param("main", UNREADABLE, REBASE_NEEDED, None, id="main-unreadable-keeps-overlap-rebase"),
    ],
)
def test_green_on_a_base_main_left_behind_asks_to_rebase(base_ref, stale, ci_passed_before, expected):
    state, _, description = ci_passed_before
    judged: list[str] = []

    def find_stale_base(sha: str) -> str | None:
        judged.append(sha)
        if stale is UNREADABLE:
            raise MainUnreadableError("HTTP 502")
        return stale

    plan = classify(
        _pr(
            base_ref=base_ref,
            ci_passed_state=state,
            ci_passed_description=description,
            current_status=GREEN_STATUS,
            marker=Marker("green", "abc123", NOW, base=CURRENT_BASE),
        ),
        GREEN,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        compare_base=lambda: pytest.fail("the base was compared again"),
        find_stale_base=find_stale_base,
    )

    assert plan.ci_passed == expected
    assert judged == ([CURRENT_BASE.sha] if base_ref == "main" else [])
    # The reason is judged again on every run, so the marker keeps the base as compared.
    assert parse_marker(plan.marker_comment).base == CURRENT_BASE


def test_green_whose_base_cannot_be_compared_is_reported():
    plan, _, _ = _classify(_pr(), GREEN, base=None)

    assert plan.state == ForkState.GREEN
    assert any("could not be compared with `main`" in item for item in plan.unknown)


KEPT_BASE = BaseCheck("kept", 300, None)


@pytest.mark.parametrize(
    ("pr_overrides", "compared", "expected_base"),
    [
        pytest.param({}, True, CURRENT_BASE, id="compared-on-decision"),
        pytest.param(
            {"current_status": GREEN_STATUS, "marker": Marker("green", "abc123", NOW, base=KEPT_BASE)},
            False,
            KEPT_BASE,
            id="kept-from-the-marker",
        ),
        pytest.param(
            {"current_status": GREEN_STATUS, "marker": Marker("green", "old-sha", NOW, base=KEPT_BASE)},
            True,
            CURRENT_BASE,
            id="not-kept-for-another-commit",
        ),
        pytest.param(
            {"current_status": GREEN_STATUS, "marker": Marker("green", "abc123", NOW)},
            True,
            CURRENT_BASE,
            id="compared-for-a-marker-without-base",
        ),
        pytest.param(
            {
                "current_status": GREEN_STATUS,
                "marker": Marker("green", "abc123", NOW, base=KEPT_BASE),
                "last_base_change_at": NOW,
                "status_created_at": NOW - timedelta(hours=1),
            },
            True,
            CURRENT_BASE,
            id="compared-again-after-retarget",
        ),
    ],
)
def test_green_records_the_base_it_tested(pr_overrides, compared, expected_base):
    compare_base = mock.Mock(return_value=CURRENT_BASE)
    plan = classify(
        _pr(**pr_overrides),
        GREEN,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        compare_base=compare_base,
    )

    assert compare_base.called is compared
    assert parse_marker(plan.marker_comment).base == expected_base
    assert f"[`{expected_base.sha[:10]}`]" in plan.marker_comment


RUNNING = ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL)


@pytest.mark.parametrize(
    ("pr_overrides", "fork", "expected_state", "lists_files", "expected_changes_ci"),
    [
        pytest.param({}, RUNNING, ForkState.RUNNING, True, False, id="new-pull-request"),
        pytest.param(
            {"marker": dataclasses.replace(_marker("running"), changes_ci=False)},
            RUNNING,
            ForkState.RUNNING,
            False,
            False,
            id="recorded-no-ci-change",
        ),
        pytest.param(
            {"marker": dataclasses.replace(_marker("needs_project_ci"), changes_ci=True)},
            GREEN,
            ForkState.NEEDS_PROJECT_CI,
            False,
            True,
            id="recorded-ci-change",
        ),
        pytest.param(
            {"marker": dataclasses.replace(_marker("running", sha="older"), changes_ci=True)},
            RUNNING,
            ForkState.RUNNING,
            True,
            False,
            id="recorded-for-another-commit",
        ),
        pytest.param(
            {
                "marker": dataclasses.replace(_marker("running", days_ago=1), changes_ci=True),
                "last_base_change_at": NOW - timedelta(hours=1),
            },
            RUNNING,
            ForkState.RUNNING,
            True,
            False,
            id="retargeted-since",
        ),
        pytest.param(
            {"marker": _marker("green"), "current_status": GREEN_STATUS},
            GREEN,
            ForkState.GREEN,
            True,
            False,
            id="marker-from-before-the-record",
        ),
        pytest.param(
            {"marker": _marker("green_unverified"), "current_status": GREEN_STATUS},
            GREEN,
            ForkState.GREEN,
            True,
            False,
            id="marker-of-a-renamed-state",
        ),
    ],
)
def test_ci_change_is_decided_once_per_head_commit_and_base(
    pr_overrides, fork, expected_state, lists_files, expected_changes_ci
):
    plan, _, changes = _classify(_pr(**pr_overrides), fork, changes_ci_files=False)

    assert plan.state == expected_state
    assert changes.called is lists_files
    assert plan.attention == []
    assert parse_marker(plan.marker_comment).changes_ci is expected_changes_ci


@pytest.mark.parametrize(
    ("pr_overrides", "expected_state", "lists_files", "expected_ci_passed"),
    [
        pytest.param({}, ForkState.NEEDS_PROJECT_CI, True, CHANGES_CI_PASSED, id="no-status"),
        pytest.param(
            {"current_status": ("pending", RUN_URL, "No action needed: CI is running in the fork")},
            ForkState.NEEDS_PROJECT_CI,
            True,
            CHANGES_CI_PASSED,
            id="running-status",
        ),
        pytest.param(
            {
                "current_status": GREEN_STATUS,
                "status_created_at": NOW - timedelta(hours=3),
                "last_base_change_at": NOW - timedelta(hours=2),
            },
            ForkState.NEEDS_PROJECT_CI,
            True,
            CHANGES_CI_PASSED,
            id="green-status-from-before-the-retarget",
        ),
        pytest.param(
            {
                "current_status": GREEN_STATUS,
                "status_created_at": NOW - timedelta(hours=1),
                "last_base_change_at": NOW - timedelta(hours=2),
            },
            ForkState.GREEN,
            False,
            CI_PASSED,
            id="green-status-after-the-retarget",
        ),
        pytest.param({"current_status": GREEN_STATUS}, ForkState.GREEN, False, CI_PASSED, id="green-status"),
        pytest.param(
            {"current_status": ("success", RUN_URL, "Maintainers' turn: review (130 jobs passed)")},
            ForkState.GREEN,
            False,
            CI_PASSED,
            id="green-status-with-job-counts",
        ),
        pytest.param(
            {"current_status": ("success", RUN_URL, "Author's turn: mark it ready for review")},
            ForkState.GREEN,
            False,
            CI_PASSED,
            id="green-author-draft-status",
        ),
    ],
)
def test_a_recorded_answer_reaches_green_only_with_a_green_status(
    pr_overrides, expected_state, lists_files, expected_ci_passed
):
    marker = Marker("running", "abc123", NOW - timedelta(minutes=30), gate_checked=True, changes_ci=False)

    plan, _, changes = _classify(_pr(marker=marker, **pr_overrides), GREEN, changes_ci_files=True)

    assert plan.state == expected_state
    assert changes.called is lists_files
    assert plan.ci_passed == expected_ci_passed


def _record_calls(calls: list[str], name: str, result):
    def call():
        calls.append(name)
        return result

    return call


@pytest.mark.parametrize(
    ("state", "fork", "changes_ci"),
    [
        pytest.param("running", RUNNING, False, id="running"),
        pytest.param("needs_project_ci", RUNNING, True, id="needs-project-ci"),
    ],
)
def test_a_retargeted_pull_request_is_checked_once(state, fork, changes_ci):
    pr = _pr(
        marker=Marker(state, "abc123", NOW - timedelta(days=2), gate_checked=True, changes_ci=changes_ci),
        last_base_change_at=NOW - timedelta(hours=1),
    )
    calls: list[str] = []

    def run(pr, now):
        return classify(
            pr,
            fork,
            config=CONFIG,
            now=now,
            repo=REPO,
            find_bypass_run=lambda: None,
            changes_ci_files=_record_calls(calls, "changes_ci_files", changes_ci),
            find_gate_change=_record_calls(calls, "find_gate_change", None),
        )

    first = run(pr, NOW)

    assert calls == ["find_gate_change", "changes_ci_files"]
    calls.clear()

    second = run(
        dataclasses.replace(
            pr, marker=parse_marker(first.marker_comment), marker_comment_body=first.marker_comment
        ),
        NOW + timedelta(minutes=5),
    )

    assert calls == []
    assert second.state == first.state


@pytest.mark.parametrize(
    ("status_created_at", "lists_files", "reposts_status"),
    [
        pytest.param(NOW - timedelta(hours=2), True, True, id="status-before-retarget"),
        pytest.param(None, True, True, id="status-time-unknown"),
    ],
)
def test_green_trust_is_decided_again_after_retargeting(status_created_at, lists_files, reposts_status):
    pr = _pr(
        current_status=GREEN_STATUS,
        status_created_at=status_created_at,
        last_base_change_at=NOW - timedelta(hours=1),
    )

    plan, _, changes = _classify(pr, GREEN, changes_ci_files=False)

    assert plan.state == ForkState.GREEN
    assert changes.called is lists_files
    assert (plan.status == GREEN_STATUS) is reposts_status


def test_a_green_unverified_marker_converges_in_one_run():
    old_status = (
        "pending",
        RUN_URL,
        "Fork CI passed, but CI files changed - a maintainer must run project CI",
    )
    pr = _pr(
        is_draft=False,
        labels=("fork ci required", "needs project ci"),
        marker=Marker("green_unverified", "abc123", NOW - timedelta(days=3), gate_checked=True),
        marker_comment_id=7,
        current_status=old_status,
        ci_run_started_state="success",
    )

    jobs_key = "7:1:SUCCESS:130:0"
    calls: list[str] = []

    def run(pr):
        return classify(
            pr,
            GREEN,
            config=CONFIG,
            now=NOW,
            repo=REPO,
            find_bypass_run=lambda: None,
            changes_ci_files=_record_calls(calls, "changes_ci_files", True),
            jobs_reported=jobs_key,
            find_gate_change=_record_calls(calls, "find_gate_change", None),
        )

    first = run(pr)

    assert first.state == ForkState.NEEDS_PROJECT_CI
    assert (first.add_labels, first.remove_labels, first.draft) == ([], [], None)
    assert (first.unknown, first.attention) == ([], [])
    assert first.status == NEEDS_PROJECT_CI_STATUS
    assert first.ci_passed == CHANGES_CI_PASSED
    assert calls == ["changes_ci_files"]
    calls.clear()

    second = run(
        dataclasses.replace(
            pr,
            marker=parse_marker(first.marker_comment),
            marker_comment_body=first.marker_comment,
            current_status=first.status,
            ci_passed_state=first.ci_passed[0],
            ci_passed_description=first.ci_passed[2],
        )
    )

    assert second == Plan(state=ForkState.NEEDS_PROJECT_CI)
    assert calls == []
    assert parse_marker(first.marker_comment).jobs == jobs_key


@pytest.mark.parametrize(
    "fork",
    [
        pytest.param(GREEN, id="fork-green"),
        pytest.param(RUNNING, id="fork-running"),
        pytest.param(ForkObservation(workflow_state="disabled_fork"), id="fork-not-set-up"),
    ],
)
def test_a_head_shared_across_bases_needs_project_ci_whatever_the_fork_does(fork):
    plan, _, _ = _classify(
        _pr(is_draft=False, current_status=GREEN_STATUS),
        fork,
        changes_ci_files=False,
        head_shared_across_bases=True,
    )

    assert plan.state == ForkState.NEEDS_PROJECT_CI
    assert plan.add_labels == ["needs project ci"]
    assert plan.status == NEEDS_PROJECT_CI_STATUS
    assert plan.ci_passed == NEEDS_PROJECT_CI_PASSED
    assert plan.attention == [
        "another gated pull request to a different base has the same head commit, so its "
        "CI-defining changes cannot be told apart; review and add `use project ci` to verify"
    ]
    assert parse_marker(plan.marker_comment).changes_ci is False
    assert "Another pull request to a different base branch has the same head commit" in plan.marker_comment
    assert "This pull request changes CI files" not in plan.marker_comment


def test_a_head_shared_across_bases_is_reported_once():
    marker = Marker(
        "needs_project_ci", "abc123", NOW - timedelta(hours=1), gate_checked=True, changes_ci=False
    )

    plan, _, _ = _classify(_pr(is_draft=False, marker=marker), GREEN, head_shared_across_bases=True)

    assert plan.state == ForkState.NEEDS_PROJECT_CI
    assert plan.attention == []


def test_a_retarget_before_the_status_was_written_compares_the_base_again():
    marker = Marker(
        "green",
        "abc123",
        NOW - timedelta(hours=3),
        base=dataclasses.replace(CURRENT_BASE, sha="0" * 40),
        gate_checked=True,
        changes_ci=False,
    )
    pr = _pr(
        marker=marker,
        current_status=GREEN_STATUS,
        status_created_at=NOW - timedelta(hours=1),
        last_base_change_at=NOW - timedelta(hours=2),
    )

    plan, _, _ = _classify(pr, GREEN)

    assert parse_marker(plan.marker_comment).base == CURRENT_BASE


def test_an_author_draft_on_a_head_shared_across_bases_waits_for_its_author():
    plan, _, _ = _classify(_pr(last_draft_actor="someone"), GREEN, head_shared_across_bases=True)

    assert plan.state == ForkState.NEEDS_PROJECT_CI
    assert plan.status == (*NEEDS_PROJECT_CI_STATUS[:2], "Author's turn: mark it ready for review")
    assert "**Author's turn: mark it ready for review**" in plan.marker_comment
    assert plan.add_labels == []


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        pytest.param(("success", RUN_URL, "Maintainers' turn: review (12 jobs passed)"), "green", id="green"),
        pytest.param(
            ("success", RUN_URL, "Author's turn: rebase and push (12 jobs passed)"),
            "green",
            id="green-on-an-old-base",
        ),
        pytest.param(
            ("pending", RUN_URL, "No action needed: CI is running in the fork (1 job passed)"),
            "running",
            id="running",
        ),
        pytest.param(
            (
                "error",
                RUN_URL,
                "Maintainers' turn: check the project CI run that should not have run (3 jobs passed)",
            ),
            None,
            id="count-on-a-state-without-one",
        ),
        pytest.param(
            ("success", RUN_URL, "Maintainers' turn: review (many jobs passed)"), None, id="no-number"
        ),
        pytest.param(
            ("failure", RUN_URL, "Author's turn: fix the failed jobs (97 jobs passed, 31 cancelled)"),
            "failed",
            id="with-cancelled",
        ),
        pytest.param(
            ("success", RUN_URL, "Fork CI passed - see Details (12 jobs passed)"),
            "green",
            id="written-before-the-turn-texts",
        ),
    ],
)
def test_status_state_reads_job_counts(status, expected):
    assert status_state(status) == expected


@pytest.mark.parametrize("case", [case for case in TURNS if case.state in STATUS_STATES])
def test_status_state_reads_back_every_turn(case):
    description = status_description(case, JobCounts(97, 31))

    assert status_state((STATUS_STATES[case.state], RUN_URL, description)) == (case.state)


@pytest.mark.parametrize(
    ("current_status", "job_counts", "expected_status"),
    [
        pytest.param(
            None,
            JobCounts(130),
            ("success", RUN_URL, "Maintainers' turn: review (130 jobs passed)"),
            id="counted",
        ),
        pytest.param(
            ("success", RUN_URL, "Maintainers' turn: review (130 jobs passed)"),
            None,
            None,
            id="count-kept-when-jobs-not-read",
        ),
        pytest.param(
            ("success", RUN_URL, "Maintainers' turn: review (129 jobs passed)"),
            JobCounts(130),
            ("success", RUN_URL, "Maintainers' turn: review (130 jobs passed)"),
            id="count-updated",
        ),
        pytest.param(
            ("success", RUN_URL, "Maintainers' turn: review (130 jobs passed, 2 cancelled)"),
            None,
            None,
            id="cancelled-count-kept",
        ),
        pytest.param(
            ("success", RUN_URL, "Author's turn: mark it ready for review (130 jobs passed)"),
            None,
            ("success", RUN_URL, "Maintainers' turn: review (130 jobs passed)"),
            id="count-kept-when-the-turn-changes",
        ),
    ],
)
def test_fork_status_shows_the_job_counts(current_status, job_counts, expected_status):
    plan = classify(
        _pr(current_status=current_status),
        GREEN,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        compare_base=lambda: CURRENT_BASE,
        job_counts=job_counts,
    )

    assert plan.state == ForkState.GREEN
    assert plan.status == expected_status


def test_fork_status_does_not_carry_a_count_into_another_state():
    running = ("pending", RUN_URL, "No action needed: CI is running in the fork (40 jobs passed)")
    plan = classify(
        _pr(current_status=running),
        GREEN,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        compare_base=lambda: CURRENT_BASE,
    )

    assert plan.status == GREEN_STATUS


def test_find_heads_shared_across_bases():
    prs = [
        _pr(number=1, head_sha="a", base_ref="main"),
        _pr(number=2, head_sha="a", base_ref="v3-1-test"),
        _pr(number=3, head_sha="b", base_ref="main"),
        _pr(number=4, head_sha="b", base_ref="main"),
    ]

    assert find_heads_shared_across_bases(prs) == {"a"}


@pytest.mark.parametrize(
    ("files", "expected"),
    [
        pytest.param(["airflow-core/src/airflow/models/dag.py"], False, id="code"),
        pytest.param([".github/workflows/ci-amd.yml"], True, id="workflow"),
        pytest.param([".github/actions/breeze/action.yml"], True, id="action"),
        pytest.param([".github/fork-ci-gate.toml"], True, id="gate-config"),
        pytest.param([".github/scripts/select_runner.py"], True, id="new-kind-of-github-file"),
        pytest.param([".github/CODEOWNERS"], False, id="codeowners"),
        pytest.param([".github/CODEOWNERS", ".github/workflows/ci-amd.yml"], True, id="exempt-and-workflow"),
        pytest.param([".github/skills/airflow-pr-draft-summary/SKILL.md"], False, id="agent-skill"),
        pytest.param([".github/instructions/code-review.instructions.md"], False, id="agent-instructions"),
        pytest.param([".github/ISSUE_TEMPLATE/bug_report.yml"], False, id="issue-template"),
        pytest.param([".github/boring-cyborg.yml"], False, id="app-config"),
        pytest.param([".github/zizmor.yml"], False, id="prek-hook-config"),
        pytest.param(["dev/breeze/src/airflow_breeze/utils/selective_checks.py"], True, id="breeze"),
        pytest.param(["dev/breeze/pyproject.toml"], True, id="breeze-project"),
        pytest.param(["dev/breeze/uv.lock"], True, id="breeze-lock"),
        pytest.param(["scripts/ci/install_breeze.sh"], True, id="breeze-install"),
        pytest.param(["scripts/ci/prek/update_providers_dependencies.py"], True, id="provider-deps-script"),
        pytest.param(["scripts/ci/prek/yaml.py"], True, id="module-next-to-provider-deps-script"),
        pytest.param(["dev/breeze/doc/ci/08_fork_ci_for_external_contributors.md"], False, id="breeze-doc"),
        pytest.param(["dev/breeze/tests/test_selective_checks.py"], False, id="breeze-tests"),
        pytest.param(["scripts/ci/testing/run_unit_tests.sh"], False, id="ci-scripts"),
        pytest.param(["Dockerfile.ci"], False, id="dockerfile"),
        pytest.param(["scripts/docker/entrypoint_ci.sh"], False, id="docker-scripts"),
        pytest.param(["scripts/in_container/run_ci_tests.sh"], False, id="in-container-scripts"),
        pytest.param([".pre-commit-config.yaml"], False, id="prek-config"),
        pytest.param([f"airflow-core/f{i}.py" for i in range(3000)], True, id="too-many-files-to-list"),
    ],
)
def test_changes_ci_definition(files, expected):
    assert changes_ci_definition(files) is expected


@pytest.mark.parametrize(
    ("entries", "expected"),
    [
        pytest.param(
            [{"filename": "docs/old.yml", "previous_filename": ".github/workflows/codeql-analysis.yml"}],
            True,
            id="moved-out-of-ci-path",
        ),
    ],
)
def test_has_ci_change_follows_renames(entries, expected):
    assert has_ci_change(lambda: entries) is expected


def test_list_pull_request_files(client):
    files = [{"filename": "README.md"}]
    client.rest_get.side_effect = [files, {"head": {"sha": "abc123"}, "base": {"ref": "main"}}]

    assert list_pull_request_files(client, REPO, _pr()) == files


@pytest.mark.parametrize(
    ("head_sha", "base_ref", "match"),
    [
        pytest.param("newer", "main", "head moved from abc123 to newer", id="head-moved"),
        pytest.param("abc123", "v3-1-test", "base changed from main to v3-1-test", id="base-changed"),
    ],
)
def test_list_pull_request_files_raises_when_the_pull_request_changed(client, head_sha, base_ref, match):
    client.rest_get.side_effect = [
        [{"filename": "README.md"}],
        {"head": {"sha": head_sha}, "base": {"ref": base_ref}},
    ]

    with pytest.raises(PullRequestChangedError, match=match):
        list_pull_request_files(client, REPO, _pr())


def test_nudge_on_transition_from_setup_required():
    plan, _, _ = _classify(_pr(marker=_marker("setup_required")), ForkObservation(workflow_state="active"))

    assert plan.state == ForkState.AWAITING_PUSH
    assert len(plan.new_comments) == 1
    assert plan.new_comments[0].startswith("**Author's turn: push a new commit**")


@pytest.mark.parametrize(
    ("marker", "workflow_state", "expected_reason"),
    [
        pytest.param(
            _marker("awaiting_push"), "disabled_manually", "was disabled in your fork", id="awaiting-push"
        ),
        pytest.param(_marker("green"), "disabled_inactivity", "no activity for 60 days", id="green"),
        pytest.param(_marker("failed"), "missing", "is missing from your fork", id="failed"),
    ],
)
def test_comment_when_workflow_disabled_after_it_worked(marker, workflow_state, expected_reason):
    plan, _, _ = _classify(_pr(marker=marker), ForkObservation(workflow_state=workflow_state))

    assert plan.state == ForkState.SETUP_REQUIRED
    assert len(plan.new_comments) == 1
    assert plan.new_comments[0].startswith("**Author's turn: enable CI in your fork again**")
    assert expected_reason in plan.new_comments[0]
    assert "gh workflow enable ci-amd.yml -R someone/airflow" in plan.new_comments[0]


@pytest.mark.parametrize(
    "marker",
    [
        pytest.param(None, id="first-run"),
        pytest.param(_marker("setup_required"), id="still-disabled"),
        pytest.param(_marker("needs_project_ci", sha="older"), id="ci-change-dropped"),
    ],
)
def test_no_disabled_comment_when_workflow_never_worked(marker):
    plan, _, _ = _classify(_pr(marker=marker), ForkObservation(workflow_state="disabled_fork"))

    assert plan.state == ForkState.SETUP_REQUIRED
    assert plan.new_comments == []


@pytest.mark.parametrize(
    ("marker", "should_close"),
    [
        pytest.param(_marker("setup_required", days_ago=7), True, id="seven-days"),
        pytest.param(_marker("setup_required", days_ago=6.9), False, id="under-seven-days"),
        pytest.param(_marker("closed", days_ago=30), False, id="reopened-after-close"),
        pytest.param(_marker("running", days_ago=30), False, id="state-changed"),
    ],
)
def test_close_clock(marker, should_close):
    pr = _pr(marker=marker, last_reopened_by_anyone_at=NOW - timedelta(days=1))
    plan, _, _ = _classify(pr, ForkObservation(workflow_state="disabled_fork"))

    assert plan.close is should_close
    if should_close:
        assert plan.state == ForkState.CLOSED
        assert '"state": "closed"' in plan.marker_comment
        assert "which restarts the 7-day period" in plan.new_comments[0]
        assert plan.status is None
    else:
        assert plan.state == ForkState.SETUP_REQUIRED


@pytest.mark.parametrize(
    ("marker", "last_comment_at", "should_close"),
    [
        pytest.param(_marker("failed", days_ago=7), None, True, id="failed-seven-days-no-comments"),
        pytest.param(
            _marker("failed", days_ago=7), NOW - timedelta(days=8), True, id="failed-seven-days-old-comments"
        ),
        pytest.param(
            _marker("failed", days_ago=7),
            NOW - timedelta(days=2),
            False,
            id="failed-seven-days-recent-comments",
        ),
        pytest.param(_marker("failed", days_ago=6.9), None, False, id="failed-under-seven-days"),
    ],
)
def test_failing_pull_request_inactivity_clock(marker, last_comment_at, should_close):
    pr = _pr(marker=marker, last_comment_at=last_comment_at)
    failed_fork = ForkObservation(suite_status="COMPLETED", suite_conclusion="FAILURE")
    plan, _, _ = _classify(pr, failed_fork)

    assert plan.close is False
    assert plan.state == ForkState.FAILED


@pytest.mark.parametrize(
    "reopened_at",
    [pytest.param(None, id="never-reopened"), pytest.param(NOW - timedelta(days=31), id="reopened-before")],
)
def test_unfinished_closure_is_retried(reopened_at):
    pr = _pr(
        marker=_marker("closed", days_ago=30),
        labels=("fork ci required", "needs project ci"),
        last_reopened_by_anyone_at=reopened_at,
    )

    plan, _, _ = _classify(pr, ForkObservation(workflow_state="disabled_fork"))

    assert plan.state == ForkState.CLOSED
    assert plan.close is True
    assert plan.marker_comment is None
    assert "which restarts the 7-day period" in plan.new_comments[0]
    assert plan.remove_labels == ["needs project ci"]


BYPASSED_STATUS = (
    "error",
    PROJECT_RUN_URL,
    "Maintainers' turn: check the project CI run that should not have run",
)


@pytest.mark.parametrize(
    ("pr_overrides", "expected_link"),
    [
        pytest.param({"current_status": BYPASSED_STATUS}, PROJECT_RUN_URL, id="never-reopened"),
        pytest.param(
            {
                "current_status": (
                    "error",
                    PROJECT_RUN_URL,
                    "Project CI ran for a gated pull request - see Details",
                )
            },
            PROJECT_RUN_URL,
            id="status-written-before-the-turn-texts",
        ),
        pytest.param(
            {"current_status": BYPASSED_STATUS, "last_reopened_by_anyone_at": NOW},
            PROJECT_RUN_URL,
            id="author-reopened",
        ),
        pytest.param({}, "https://github.com/apache/airflow/pull/42/checks", id="status-missing"),
    ],
)
def test_unfinished_tampering_closure_is_retried(pr_overrides, expected_link):
    plan, _, _ = _classify(_pr(marker=_marker("gate_bypassed", days_ago=1), **pr_overrides), GREEN)

    assert plan.state == ForkState.GATE_BYPASSED
    assert plan.close is True
    assert expected_link in plan.new_comments[0]
    assert plan.marker_comment is None


def test_since_is_kept_while_state_is_unchanged():
    marker = Marker("setup_required", "abc123", NOW - timedelta(days=2), gate_checked=True, changes_ci=False)

    plan, _, _ = _classify(_pr(marker=marker), ForkObservation(workflow_state="disabled_fork"))

    assert render_marker(marker) in plan.marker_comment


def test_unchanged_status_and_comment_are_not_reposted():
    first, _, _ = _classify(_pr(), GREEN)
    pr = _pr(
        current_status=first.status,
        marker_comment_body=first.marker_comment,
        marker_comment_id=7,
        marker=_marker("green"),
    )

    plan, _, _ = _classify(pr, GREEN)

    assert plan.status is None
    assert plan.marker_comment is None


def test_release_with_use_project_ci():
    plan, find_bypass, _ = _classify(_pr(labels=("fork ci required", "use project ci")), GREEN)

    assert plan.state == ForkState.RELEASED
    assert plan.remove_labels == ["fork ci required"]
    assert plan.draft is False
    assert plan.status == (
        "success",
        "https://github.com/apache/airflow/pull/42/checks",
        "No action needed: moved to project CI",
    )
    assert "The monitor starts eligible project CI" in plan.marker_comment
    assert "If the original run is unavailable" in plan.marker_comment
    assert WHY_FORK_CI not in plan.marker_comment
    assert plan.attention == []
    find_bypass.assert_not_called()


@pytest.mark.parametrize(
    ("ci_passed_state", "ci_passed_description", "revoked"),
    [
        pytest.param("success", FORK_CI_PASSED_DESCRIPTION, True, id="fork-success-is-revoked"),
        pytest.param("success", None, True, id="success-without-description-is-revoked"),
        pytest.param("success", CI_PASSED_PROJECT_DESCRIPTION, False, id="project-success-is-kept"),
        pytest.param("pending", CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION, False, id="pending-is-kept"),
        pytest.param(None, None, False, id="no-status-is-not-created"),
        pytest.param(
            "failure", CI_PASSED_CHANGES_CI_DESCRIPTION, True, id="failure-asking-for-the-label-is-replaced"
        ),
        pytest.param("failure", "Some other failure", False, id="other-failure-is-kept"),
    ],
)
def test_moving_to_project_ci_revokes_a_fork_success(ci_passed_state, ci_passed_description, revoked):
    pr = _pr(
        labels=("fork ci required", "use project ci"),
        ci_passed_state=ci_passed_state,
        ci_passed_description=ci_passed_description,
    )

    plan, _, _ = _classify(pr, GREEN)

    expected = (
        "pending",
        "https://github.com/apache/airflow/pull/42/checks",
        CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
    )
    assert plan.ci_passed == (expected if revoked else None)


@pytest.mark.parametrize(
    ("ci_passed_state", "ci_passed_description", "expected"),
    [
        pytest.param(None, None, CHANGES_CI_PASSED, id="no-status-fails"),
        pytest.param("success", FORK_CI_PASSED_DESCRIPTION, CHANGES_CI_PASSED, id="fork-success-fails"),
        pytest.param(
            "pending", CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION, CHANGES_CI_PASSED, id="pending-fails"
        ),
        pytest.param("failure", CI_PASSED_CHANGES_CI_DESCRIPTION, None, id="failure-is-not-written-again"),
        pytest.param("success", CI_PASSED_PROJECT_DESCRIPTION, None, id="project-success-is-kept"),
    ],
)
def test_needs_project_ci_fails_ci_passed_until_the_label(ci_passed_state, ci_passed_description, expected):
    pr = _pr(
        labels=("fork ci required",),
        ci_passed_state=ci_passed_state,
        ci_passed_description=ci_passed_description,
    )

    plan, _, _ = _classify(pr, GREEN, changes_ci_files=True)

    assert plan.ci_passed == expected


def test_base_branch_without_gate_keeps_the_ci_passed_status():
    plan, _, _ = _classify(_pr(base_ref="v2-10-test", ci_passed_state="success"), GREEN, config=None)

    assert plan.ci_passed is None


def test_base_branch_without_gate_releases():
    plan, find_bypass, _ = _classify(_pr(base_ref="v2-10-test"), GREEN, config=None)

    assert plan.state == ForkState.UNGATED
    assert plan.remove_labels == ["fork ci required"]
    assert plan.draft is False
    assert plan.status == (
        "success",
        "https://github.com/apache/airflow/pull/42/checks",
        "No action needed: the base branch uses project CI",
    )
    assert "`v2-10-test` does not use fork CI" in plan.marker_comment
    assert WHY_FORK_CI not in plan.marker_comment
    find_bypass.assert_not_called()


def test_both_override_labels_are_reported():
    plan, _, _ = _classify(_pr(labels=("fork ci required", "use project ci", "use fork ci")), GREEN)

    assert plan.state == ForkState.RELEASED
    assert len(plan.attention) == 1


def test_deleted_head_repository_reported_as_unknown():
    plan, _, _ = _classify(_pr(head_repo=None), GREEN, verify_head_repo_unavailable=lambda: True)

    assert plan.state is None
    assert plan.close is False
    assert plan.unknown == ["head repository no longer exists"]
    assert plan.new_comments == []


def test_deleted_head_repository_default_retries_safely():
    plan, _, _ = _classify(_pr(head_repo=None), GREEN)

    assert plan.state is None
    assert plan.close is False
    assert plan.unknown == ["head repository is unavailable due to GitHub API error; retrying"]
    assert plan.new_comments == []


def test_deleted_head_repository_retries_on_api_error():
    plan, _, _ = _classify(_pr(head_repo=None), GREEN, verify_head_repo_unavailable=lambda: False)

    assert plan.state is None
    assert plan.close is False
    assert plan.unknown == ["head repository is unavailable due to GitHub API error; retrying"]
    assert plan.new_comments == []


def test_check_head_repo_unavailable():
    client = mock.Mock()
    client.rest_get.return_value = {"head": {"repo": None}}
    assert check_head_repo_unavailable(client, "apache/airflow", 123) is True

    client.rest_get.return_value = {"head": {"repo": {"full_name": "user/repo"}}}
    assert check_head_repo_unavailable(client, "apache/airflow", 123) is False

    client.rest_get.return_value = None
    assert check_head_repo_unavailable(client, "apache/airflow", 123) is False

    client.rest_get.side_effect = GitHubError("500 Internal Server Error")
    assert check_head_repo_unavailable(client, "apache/airflow", 123) is False


def test_malformed_marker_is_reported_and_rewritten():
    plan, _, _ = _classify(_pr(marker_error="Malformed fork CI marker", marker_comment_id=3), GREEN)

    assert plan.unknown == ["Malformed fork CI marker"]
    assert plan.state == ForkState.GREEN
    assert plan.marker_comment is not None


@pytest.mark.parametrize(
    "fork",
    [
        pytest.param(ForkObservation(suite_status="COMPLETED", suite_conclusion="NEUTRAL"), id="neutral"),
        pytest.param(ForkObservation(suite_status="WEIRD"), id="status"),
        pytest.param(ForkObservation(workflow_state="deleted"), id="workflow-state"),
        pytest.param(ForkObservation(error="fork someone/airflow is not readable"), id="unreadable"),
    ],
)
def test_unexpected_fork_states_are_unknown(fork):
    plan, _, _ = _classify(_pr(), fork)

    assert plan.state is None
    assert len(plan.unknown) == 1
    assert plan.status is None


@pytest.mark.parametrize(
    ("pr_overrides", "checked"),
    [
        pytest.param({}, True, id="external"),
        pytest.param({"author_login": "pilot-user"}, True, id="contributor-pilot"),
        pytest.param(
            {"author_association": "MEMBER", "labels": ("fork ci required", "use fork ci")},
            False,
            id="committer-pilot-exempt",
        ),
    ],
)
def test_gate_tampering_closes(pr_overrides, checked):
    config = dataclasses.replace(CONFIG, pilot={"pilot-user": CREATED - timedelta(days=1)})

    plan, find_bypass, _ = _classify(
        _pr(is_draft=False, **pr_overrides), GREEN, bypass_run=PROJECT_RUN_URL, config=config
    )

    assert find_bypass.called is checked
    assert plan.close is checked
    if checked:
        assert plan.state == ForkState.GATE_BYPASSED
        assert plan.draft is None
        assert plan.status == BYPASSED_STATUS
        assert PROJECT_RUN_URL in plan.new_comments[0]
        assert len(plan.attention) == 1
    else:
        assert plan.state == ForkState.GREEN


# ---------------------------------------------------------------------------------------------
# Gate tampering detection from recorded runs
# ---------------------------------------------------------------------------------------------


def _job(
    name: str,
    conclusion: str | None = "skipped",
    minutes: float = 0.2,
    status: str = "completed",
    started: bool | None = None,
) -> dict:
    start = NOW - timedelta(hours=1)
    if started is None:
        started = status != "queued"
    return {
        "name": name,
        "status": status,
        "conclusion": conclusion,
        "runner_id": 1 if started else 0,
        "steps": [{"name": "Set up job"}] if started else [],
        "started_at": start.isoformat(),
        "completed_at": (start + timedelta(minutes=minutes)).isoformat() if status == "completed" else None,
    }


@pytest.mark.parametrize(
    ("jobs", "expected"),
    [
        pytest.param([_job("Fork CI gate", "success"), _job("Build info")], False, id="gate-only"),
        pytest.param(
            [_job("Fork CI gate", "success"), _job("Build info", "success")], True, id="build-info-ran"
        ),
        pytest.param(
            [_job("Fork CI gate", "success"), _job("Tests", None, status="in_progress")],
            True,
            id="job-in-progress",
        ),
        pytest.param(
            [_job("Fork CI gate", "success"), _job("Tests", None, status="queued")],
            False,
            id="queued-job-is-not-counted",
        ),
        pytest.param([_job("Fork CI gate", None, status="queued")], False, id="gate-waiting-for-a-runner"),
        pytest.param([_job("Fork CI gate", None, status="in_progress")], True, id="gate-running-for-an-hour"),
        pytest.param([_job("Build info", "success")], True, id="gate-removed"),
        pytest.param(
            [_job("Fork CI gate", "success"), _job("Fork CI gate", "success")], True, id="gate-twice"
        ),
        pytest.param([_job("Fork CI gate", "success", minutes=30)], True, id="work-under-gate-name"),
        pytest.param(
            [
                _job("Check if the run is needed", "success"),
                _job("Fork CI gate", "success"),
                _job("Build info"),
                _job("CI passed (project CI not run)", "success"),
            ],
            False,
            id="gated-run-with-every-job-it-runs",
        ),
        pytest.param(
            [_job("Fork CI gate", "success"), _job("Check if the run is needed", "success", minutes=30)],
            True,
            id="work-under-check-run-needed-name",
        ),
        pytest.param(
            [_job("Fork CI gate", "success"), _job("CI passed (project CI not run)", "success", minutes=30)],
            True,
            id="work-under-ci-passed-name",
        ),
        pytest.param(
            [
                _job("Check if the run is needed", "cancelled", started=False),
                _job("Fork CI gate", "cancelled", started=False),
                _job("Build info", "cancelled", started=False),
                _job("Tests", "cancelled", started=False),
                _job("CI passed", "failure"),
            ],
            False,
            id="cancelled-before-the-gate-started",
        ),
        pytest.param(
            [
                _job("Check if the run is needed", "cancelled", started=False),
                _job("Fork CI gate", "cancelled", started=False),
                _job("Build info", "cancelled", started=False),
                _job("CI passed (run cancelled)", "success"),
            ],
            False,
            id="cancelled-run-reporting-ci-passed-run-cancelled",
        ),
        pytest.param(
            [_job("Fork CI gate", "cancelled", minutes=30, started=False)],
            False,
            id="gate-cancelled-after-queueing-for-30-minutes",
        ),
        pytest.param(
            [_job("Fork CI gate", "success"), _job("CI passed", "success", minutes=30)],
            True,
            id="work-under-cancelled-run-ci-passed-name",
        ),
        pytest.param(
            [
                _job("Fork CI gate", "success"),
                _job("CI passed", "success", minutes=4),
                _job("CI passed", "success", minutes=4),
            ],
            True,
            id="work-split-across-short-ci-passed-jobs",
        ),
        pytest.param(
            [
                _job("Fork CI gate", "success"),
                _job("CI passed", "success"),
                _job("CI passed (project CI not run)", "success"),
            ],
            True,
            id="both-ci-passed-names",
        ),
        pytest.param(
            [
                _job("Fork CI gate", "success"),
                _job("Check if the run is needed", "success", minutes=4),
                _job("Check if the run is needed", "success", minutes=4),
            ],
            True,
            id="work-split-across-short-check-run-needed-jobs",
        ),
    ],
)
def test_jobs_show_project_ci(jobs, expected):
    assert jobs_show_project_ci(jobs, NOW) is expected


def _run(
    run_id: int,
    *,
    path=".github/workflows/ci-amd.yml",
    minutes=20.0,
    sha="sha-old",
    age_hours=1.0,
    event="pull_request",
    status="completed",
    run_attempt=1,
):
    created = NOW - timedelta(hours=age_hours)
    return {
        "id": run_id,
        "path": path,
        "html_url": f"https://github.com/apache/airflow/actions/runs/{run_id}",
        "head_sha": sha,
        "head_repository": {"full_name": "someone/airflow"},
        "head_branch": "my-change",
        "created_at": created.isoformat(),
        "run_started_at": created.isoformat(),
        "updated_at": (created + timedelta(minutes=minutes)).isoformat(),
        "status": status,
        "event": event,
        "run_attempt": run_attempt,
    }


BASE_TRIGGERS = {
    "ci-amd.yml": frozenset({"schedule", "pull_request", "push", "workflow_dispatch"}),
    "ci-arm.yml": frozenset({"schedule", "push", "workflow_dispatch"}),
    "codeql-analysis.yml": frozenset({"pull_request", "push", "schedule"}),
}


def _finder(
    client,
    runs,
    *,
    jobs=(),
    compare_files=(".github/workflows/ci-amd.yml",),
    total_count=None,
    other_pulls=(),
    is_gated_base=lambda base_ref: True,
    attempt_conclusions=None,
):
    """:param attempt_conclusions: per earlier attempt number, its conclusion; None fails the read."""
    attempt_conclusions = attempt_conclusions or {}

    def rest_get_pages(path):
        event = path.split("event=", 1)[1].split("&", 1)[0]
        event_runs = [run for run in runs if run["event"] == event]
        count = len(event_runs) if total_count is None else total_count
        return [{"total_count": count, "workflow_runs": event_runs}]

    def rest_get(path, paginate=False, items_key=None):
        if "/compare/" in path:
            assert not paginate, "the compare API returns files only on its first page"
            return {"files": [{"filename": name} for name in compare_files]}
        if "/pulls?head=" in path:
            return [{"number": 42, "closed_at": None}, *other_pulls]
        if "/attempts/" in path:
            attempt = int(path.rsplit("/", 1)[1])
            if attempt_conclusions.get(attempt, "missing") is None:
                raise GitHubError("gh api failed: HTTP 502")
            return {"run_attempt": attempt, "conclusion": attempt_conclusions.get(attempt)}
        raise AssertionError(path)

    client.rest_get_pages.side_effect = rest_get_pages
    client.rest_get.side_effect = rest_get
    client.get_run_jobs.return_value = list(jobs)
    return BypassFinder(client, repo=REPO, now=NOW, base_triggers=BASE_TRIGGERS, is_gated_base=is_gated_base)


@pytest.fixture(autouse=True)
def mock_project_ci_heads():
    with mock.patch(
        "airflow_breeze.utils.fork_ci_reconcile.find_project_ci_label_heads", autospec=True
    ) as mock_heads:
        mock_heads.return_value = set()
        yield mock_heads


@pytest.fixture(autouse=True)
def mock_report_project_ci_passed():
    with mock.patch(
        "airflow_breeze.utils.fork_ci_reconcile.report_project_ci_passed", autospec=True
    ) as mock_report:
        mock_report.return_value = []
        yield mock_report


@pytest.fixture(autouse=True)
def mock_find_unindexed():
    """Full runs list recent pull requests from REST; tests of that set what it finds."""
    with mock.patch(
        "airflow_breeze.utils.fork_ci_reconcile.find_unindexed_pull_requests", autospec=True
    ) as mock_find:
        mock_find.return_value = []
        yield mock_find


@pytest.fixture
def client():
    github = mock.create_autospec(GitHubClient, instance=True)
    github.repo = REPO
    github.calls = {}
    github.rate_limited = 0
    return github


@pytest.fixture(autouse=True)
def up_to_date_in_run_reconcile():
    """
    Keep ``run_reconcile`` tests to the searches they list; the up-to-date pass has its own tests.

    The tests of the pass call the functions imported here, which this patch does not replace.
    """
    with (
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.report_ci_up_to_date", autospec=True, return_value=[]
        ) as report,
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.find_rebase_cutoff", autospec=True, return_value=None
        ) as find_cutoff,
    ):
        yield report, find_cutoff


TAMPERED_JOBS = [_job("Fork CI gate", "success"), _job("Build info", "success")]


def test_finder_catches_a_tampered_run_still_in_progress(client):
    """A tampered run that outlasts the tamper window must be caught while it runs."""
    finder = _finder(client, [_run(7, status="in_progress", age_hours=5.5)], jobs=TAMPERED_JOBS)

    assert finder.find(_pr()) == "https://github.com/apache/airflow/actions/runs/7"


@pytest.mark.parametrize(
    ("joined_hours_ago", "expected"),
    [
        pytest.param(0.5, None, id="run-before-joining-was-legitimate"),
        pytest.param(2, "https://github.com/apache/airflow/actions/runs/7", id="run-after-joining"),
    ],
)
def test_finder_leaves_out_runs_of_an_older_pilot_pull_request_before_joining(
    client, joined_hours_ago, expected
):
    finder = _finder(client, [_run(7, age_hours=1)], jobs=TAMPERED_JOBS)

    assert finder.find(_pr(pilot_joined_at=NOW - timedelta(hours=joined_hours_ago))) == expected


def test_finder_catches_a_tampered_run_on_an_earlier_commit(client):
    finder = _finder(client, [_run(7, sha="tampered")], jobs=TAMPERED_JOBS)

    assert finder.find(_pr(head_sha="restored")) == "https://github.com/apache/airflow/actions/runs/7"


@pytest.mark.parametrize(
    ("runs", "jobs", "compare_files", "pr_overrides"),
    [
        pytest.param([_run(7, minutes=1)], TAMPERED_JOBS, (".github/workflows/x.yml",), {}, id="short-run"),
        pytest.param(
            [_run(7, status="queued")],
            TAMPERED_JOBS,
            (".github/workflows/x.yml",),
            {},
            id="queued-run-waiting-for-a-runner",
        ),
        pytest.param(
            [_run(7, status="in_progress", age_hours=0.05)],
            TAMPERED_JOBS,
            (".github/workflows/x.yml",),
            {},
            id="run-started-moments-ago",
        ),
        pytest.param(
            [_run(7)], [_job("Fork CI gate", "success")], (".github/workflows/x.yml",), {}, id="gate-held"
        ),
        pytest.param([_run(7)], TAMPERED_JOBS, ("airflow-core/x.py",), {}, id="no-workflow-change"),
        pytest.param(
            [_run(7)],
            TAMPERED_JOBS,
            (".github/workflows/x.yml",),
            {"last_project_ci_unlabel_at": NOW - timedelta(minutes=30)},
            id="ran-while-use-project-ci",
        ),
        pytest.param(
            [_run(7)],
            TAMPERED_JOBS,
            (".github/workflows/x.yml",),
            {"last_reopened_at": NOW - timedelta(minutes=30)},
            id="before-maintainer-reopened",
        ),
        pytest.param(
            [_run(7, path=".github/workflows/codeql-analysis.yml")],
            (),
            (".github/workflows/x.yml",),
            {},
            id="base-workflow",
        ),
        pytest.param(
            [{**_run(7), "head_branch": "other"}],
            TAMPERED_JOBS,
            (".github/workflows/x.yml",),
            {},
            id="other-branch",
        ),
    ],
)
def test_finder_ignores_legitimate_runs(client, runs, jobs, compare_files, pr_overrides):
    finder = _finder(client, runs, jobs=jobs, compare_files=compare_files)

    assert finder.find(_pr(**pr_overrides)) is None


@pytest.mark.parametrize(
    "run",
    [
        pytest.param(_run(9, path=".github/workflows/injected.yml", minutes=1), id="injected-workflow"),
        pytest.param(
            _run(9, path=".github/workflows/ci-arm.yml", minutes=1), id="pull-request-added-to-ci-arm"
        ),
        pytest.param(
            _run(9, path=".github/workflows/ci-amd.yml", minutes=1, event="pull_request_review"),
            id="review-trigger-added",
        ),
        pytest.param(
            _run(9, path=".github/workflows/codeql-analysis.yml", event="pull_request_review_comment"),
            id="review-comment-trigger-added",
        ),
    ],
)
def test_finder_catches_triggers_the_base_branch_does_not_have(client, run):
    finder = _finder(client, [run], jobs=[_job("Tests", "success")])

    assert finder.find(_pr()) == "https://github.com/apache/airflow/actions/runs/9"


def test_load_workflow_triggers(tmp_path):
    (tmp_path / "bare-on.yml").write_text("on:\n  pull_request:\n  push:\n")
    (tmp_path / "string.yaml").write_text("on: push\n")
    (tmp_path / "list.yml").write_text("'on': [schedule, workflow_dispatch]\n")
    (tmp_path / "empty.yml").write_text("")
    (tmp_path / "notes.txt").write_text("on: push\n")

    assert load_workflow_triggers(tmp_path) == {
        "bare-on.yml": frozenset({"pull_request", "push"}),
        "empty.yml": frozenset(),
        "list.yml": frozenset({"schedule", "workflow_dispatch"}),
        "string.yaml": frozenset({"push"}),
    }


def test_repository_workflow_triggers_are_readable():
    triggers = load_workflow_triggers(AIRFLOW_ROOT_PATH / ".github" / "workflows")

    assert "pull_request" in triggers["ci-amd.yml"]
    assert "pull_request" not in triggers["ci-arm.yml"]


def test_finder_fails_closed_on_a_change_set_it_cannot_check(client):
    finder = _finder(client, [_run(7)], jobs=TAMPERED_JOBS, compare_files=[f"f{i}.py" for i in range(300)])

    assert finder.find(_pr()) == "https://github.com/apache/airflow/actions/runs/7"


def test_finder_ignores_runs_made_while_the_base_had_no_gate(client):
    finder = _finder(
        client, [_run(7)], jobs=TAMPERED_JOBS, is_gated_base=lambda base_ref: base_ref != "v2-10-test"
    )
    pr = _pr(base_changes=((NOW - timedelta(minutes=30), "v2-10-test", "main"),))

    assert finder.find(pr) is None


@pytest.mark.parametrize(
    "other_pulls",
    [
        pytest.param([{"number": 43, "closed_at": None}], id="open"),
        pytest.param(
            [{"number": 43, "closed_at": (NOW - timedelta(hours=2)).isoformat()}], id="closed-recently"
        ),
    ],
)
def test_finder_reports_a_run_another_pull_request_may_own(client, other_pulls):
    finder = _finder(client, [_run(7)], jobs=TAMPERED_JOBS, other_pulls=other_pulls)

    assert finder.find(_pr()) is None
    assert finder.ambiguous == [
        (
            42,
            "project CI run https://github.com/apache/airflow/actions/runs/7 may have bypassed the gate, "
            "but it could also belong to #43 from the same branch; not closed, check it",
        )
    ]


def test_finder_catches_a_workflow_moved_away(client):
    finder = _finder(client, [_run(7)], jobs=TAMPERED_JOBS)
    client.rest_get.side_effect = lambda path, paginate=False, items_key=None: (
        [{"number": 42, "closed_at": None}]
        if "/pulls?head=" in path
        else {"files": [{"filename": "docs/x.yml", "previous_filename": ".github/workflows/x.yml"}]}
    )

    assert finder.find(_pr()) == "https://github.com/apache/airflow/actions/runs/7"


@pytest.mark.parametrize(
    ("total_count", "incomplete"),
    [
        pytest.param(None, False, id="complete"),
        pytest.param(1500, True, id="listing-truncated"),
    ],
)
def test_finder_reports_an_incomplete_run_listing(client, total_count, incomplete):
    finder = _finder(client, [_run(7)], total_count=total_count)

    assert (finder.incomplete is not None) is incomplete


GATED_JOBS = [
    _job("Check if the run is needed", "success"),
    _job("Fork CI gate", "success"),
    _job("Build info", started=False),
    _job("CI passed (project CI not run)", "success"),
]


@pytest.mark.parametrize(
    ("jobs", "expected"),
    [
        pytest.param(GATED_JOBS, True, id="gated"),
        pytest.param([*GATED_JOBS[:2], _job("Build info", "success"), GATED_JOBS[3]], False, id="ci-ran"),
        pytest.param(
            [*GATED_JOBS[:3], _job("CI passed (run cancelled)", "success")], False, id="run-cancelled"
        ),
        pytest.param(GATED_JOBS[1:], False, id="check-run-needed-missing"),
        pytest.param(
            [GATED_JOBS[0], _job("Fork CI gate", "failure"), *GATED_JOBS[2:]], False, id="gate-failed"
        ),
        pytest.param(
            [*GATED_JOBS[:2], _job("Build info", "cancelled"), GATED_JOBS[3]], False, id="cancelled"
        ),
    ],
)
def test_is_gated_skip_run(jobs, expected):
    assert is_gated_skip_run(jobs, NOW) is expected


CANCELLED_JOBS = [
    _job("Check if the run is needed", "success"),
    _job("Fork CI gate", "cancelled"),
    _job("Build info", "cancelled", started=False),
    _job("Tests", "cancelled", started=False),
    _job("CI passed (run cancelled)", "success"),
]


@pytest.mark.parametrize(
    ("jobs", "expected"),
    [
        pytest.param(CANCELLED_JOBS, True, id="cancelled-while-the-gate-ran"),
        pytest.param(
            [*CANCELLED_JOBS[:2], _job("Build info", "cancelled"), *CANCELLED_JOBS[3:]],
            False,
            id="cancelled-after-build-info-started",
        ),
        pytest.param([*CANCELLED_JOBS[:4], _job("CI passed", "failure")], False, id="failed-ci-passed"),
        pytest.param(GATED_JOBS, False, id="gated-not-cancelled"),
        pytest.param(
            [_job("Fork CI gate", "cancelled", minutes=30), *CANCELLED_JOBS[2:]],
            False,
            id="work-under-the-gate-name",
        ),
    ],
)
def test_is_cancelled_gate_run(jobs, expected):
    assert is_cancelled_gate_run(jobs, NOW) is expected


@pytest.mark.parametrize(
    ("runs", "jobs", "compare_files", "expected_ids"),
    [
        pytest.param([_run(7, minutes=1)], GATED_JOBS, ("README.md",), [7], id="gated"),
        pytest.param([_run(7, minutes=1)], CANCELLED_JOBS, ("README.md",), [7], id="cancelled"),
        pytest.param(
            [_run(7, minutes=1)],
            CANCELLED_JOBS,
            (".github/workflows/ci-amd.yml",),
            [],
            id="cancelled-with-workflows-changed",
        ),
        pytest.param([_run(7, minutes=1)], TAMPERED_JOBS, ("README.md",), [], id="project-ci-ran"),
        pytest.param(
            [_run(7, minutes=1, status="in_progress")], GATED_JOBS, ("README.md",), [], id="in-progress"
        ),
        pytest.param(
            [_run(7, minutes=1, path=".github/workflows/codeql-analysis.yml")],
            GATED_JOBS,
            ("README.md",),
            [],
            id="other-workflow",
        ),
        pytest.param(
            [_run(7, minutes=1, event="pull_request_review")],
            GATED_JOBS,
            ("README.md",),
            [],
            id="other-event",
        ),
        pytest.param(
            [_run(7, minutes=1)], GATED_JOBS, (".github/workflows/ci-amd.yml",), [], id="workflows-changed"
        ),
        pytest.param([_run(7, minutes=1, run_attempt=3)], GATED_JOBS, ("README.md",), [], id="re-run"),
        pytest.param(
            [_run(7, minutes=1)],
            GATED_JOBS,
            tuple(f"f{i}.py" for i in range(300)),
            [],
            id="too-large-to-check",
        ),
    ],
)
def test_finder_finds_gated_runs(client, runs, jobs, compare_files, expected_ids):
    finder = _finder(client, runs, jobs=jobs, compare_files=compare_files)

    assert [run.id for run in finder.find_gated_runs(_pr())] == expected_ids


@pytest.mark.parametrize(
    ("run_attempt", "attempt_conclusions", "expected_ids", "attempts_read"),
    [
        pytest.param(2, {1: "action_required"}, [7], [1], id="approved-after-waiting"),
        pytest.param(2, {1: "failure"}, [], [1], id="earlier-attempt-ran"),
        pytest.param(2, {1: None}, [], [1], id="earlier-attempt-unreadable"),
        pytest.param(3, {1: "action_required", 2: "action_required"}, [], [], id="re-run-after-approval"),
    ],
)
def test_finder_finds_gated_runs_approved_after_waiting(
    client, run_attempt, attempt_conclusions, expected_ids, attempts_read
):
    finder = _finder(
        client,
        [_run(7, minutes=1, run_attempt=run_attempt)],
        jobs=GATED_JOBS,
        compare_files=("README.md",),
        attempt_conclusions=attempt_conclusions,
    )

    assert [run.id for run in finder.find_gated_runs(_pr())] == expected_ids
    assert [
        int(call.args[0].rsplit("/", 1)[1])
        for call in client.rest_get.call_args_list
        if "/attempts/" in call.args[0]
    ] == attempts_read


# ---------------------------------------------------------------------------------------------
# GitHub data gathering and the run loop
# ---------------------------------------------------------------------------------------------


def _pr_node(number: int, **overrides) -> dict:
    node = {
        "number": number,
        "id": f"PR_{number}",
        "isDraft": True,
        "createdAt": "2026-11-01T00:00:00Z",
        "authorAssociation": "CONTRIBUTOR",
        "baseRefName": "main",
        "headRefName": f"branch-{number}",
        "headRefOid": f"sha{number}",
        "author": {"login": "someone"},
        "headRepository": {"nameWithOwner": "someone/my-airflow"},
        "labels": {"nodes": [{"name": "fork ci required"}]},
        "timelineItems": {"nodes": []},
        "commits": {"nodes": [{"commit": {"oid": f"sha{number}", "status": None}}]},
        "comments": {"nodes": []},
    }
    node.update(overrides)
    return node


def _search_result(*nodes: dict) -> dict:
    return {"search": {"pageInfo": {"hasNextPage": False, "endCursor": None}, "nodes": list(nodes)}}


def test_parse_pull_request_reads_timeline_status_and_marker():
    marker = _marker("running")
    node = _pr_node(
        1,
        timelineItems={
            "nodes": [
                {
                    "__typename": "ConvertToDraftEvent",
                    "createdAt": "2026-11-02T00:00:00Z",
                    "actor": {"login": "x"},
                },
                {
                    "__typename": "UnlabeledEvent",
                    "createdAt": "2026-11-03T00:00:00Z",
                    "label": {"name": "use project ci"},
                },
                {
                    "__typename": "UnlabeledEvent",
                    "createdAt": "2026-11-03T12:00:00Z",
                    "label": {"name": "use fork ci"},
                },
                {
                    "__typename": "ConvertToDraftEvent",
                    "createdAt": "2026-11-04T00:00:00Z",
                    "actor": {"login": "github-actions"},
                },
                {
                    "__typename": "ReopenedEvent",
                    "createdAt": "2026-11-05T00:00:00Z",
                    "actor": {"login": "maintainer"},
                },
                {
                    "__typename": "ReopenedEvent",
                    "createdAt": "2026-11-06T00:00:00Z",
                    "actor": {"login": "someone"},
                },
                {
                    "__typename": "BaseRefChangedEvent",
                    "createdAt": "2026-11-07T00:00:00Z",
                    "previousRefName": "v3-1-test",
                    "currentRefName": "main",
                },
            ]
        },
        commits={
            "nodes": [
                {
                    "commit": {
                        "oid": "sha1",
                        "status": {
                            "context": {
                                "state": "PENDING",
                                "targetUrl": "u",
                                "description": "d",
                                "createdAt": "2026-11-08T00:00:00Z",
                            },
                            "ciPassed": {"state": "SUCCESS"},
                        },
                    }
                }
            ]
        },
        comments={
            "nodes": [
                {"databaseId": 5, "body": render_marker(marker), "author": {"login": "github-actions"}},
                {"databaseId": 6, "body": render_marker(_marker("green")), "author": {"login": "someone"}},
                {
                    "databaseId": 7,
                    "body": f"Echoed title: {render_marker(_marker('green'))}",
                    "author": {"login": "github-actions"},
                },
            ]
        },
    )

    pr = parse_pull_request(node)

    assert pr.last_draft_actor == "github-actions"
    assert pr.last_project_ci_unlabel_at == datetime(2026, 11, 3, tzinfo=UTC)
    assert pr.last_reopened_at == datetime(2026, 11, 5, tzinfo=UTC)
    assert pr.last_reopened_by_anyone_at == datetime(2026, 11, 6, tzinfo=UTC)
    assert pr.last_base_change_at == datetime(2026, 11, 7, tzinfo=UTC)
    assert pr.base_changes == ((datetime(2026, 11, 7, tzinfo=UTC), "v3-1-test", "main"),)
    assert pr.current_status == ("pending", "u", "d")
    assert pr.status_created_at == datetime(2026, 11, 8, tzinfo=UTC)
    assert pr.ci_passed_state == "success"
    assert pr.marker == marker
    assert pr.marker_comment_id == 5
    assert pr.head_repo == "someone/my-airflow"
    assert pr.head_ref == "branch-1"


def test_parse_pull_request_leaves_statuses_of_another_commit_unread():
    node = _pr_node(
        1,
        commits={
            "nodes": [
                {
                    "commit": {
                        "oid": "older-dated-commit",
                        "status": {
                            "context": {
                                "state": "SUCCESS",
                                "targetUrl": "u",
                                "description": "d",
                                "createdAt": "2026-11-08T00:00:00Z",
                            },
                            "ciPassed": {"state": "SUCCESS"},
                        },
                    }
                }
            ]
        },
    )

    pr = parse_pull_request(node)

    assert pr.head_status_unread is True
    assert pr.current_status is None
    assert pr.status_created_at is None
    assert pr.ci_passed_state is None


@pytest.mark.parametrize(
    ("statuses", "expected_status", "expected_ci_passed"),
    [
        pytest.param(
            [
                {
                    "context": STATUS_CONTEXT,
                    "state": "pending",
                    "target_url": "u",
                    "description": "d",
                    "created_at": "2026-11-08T00:00:00Z",
                },
                {"context": CI_PASSED_CONTEXT, "state": "success"},
                {"context": "other", "state": "failure"},
            ],
            ("pending", "u", "d"),
            "success",
            id="both-statuses",
        ),
        pytest.param([], None, None, id="no-statuses"),
        pytest.param(
            [
                *({"context": f"{JOB_STATUS_CONTEXT_PREFIX}job {i}", "state": "success"} for i in range(150)),
                {"context": CI_PASSED_CONTEXT, "state": "success"},
            ],
            None,
            "success",
            id="ci-passed-after-many-job-statuses",
        ),
    ],
)
def test_read_head_status(client, statuses, expected_status, expected_ci_passed):
    client.rest_get.return_value = statuses
    pr = dataclasses.replace(parse_pull_request(_pr_node(1)), head_status_unread=True)

    read = read_head_status(client, REPO, pr)

    client.rest_get.assert_called_once_with(
        f"repos/{REPO}/commits/sha1/status?per_page=100", paginate=True, items_key="statuses"
    )
    assert read.current_status == expected_status
    assert read.ci_passed_state == expected_ci_passed
    assert read.head_status_unread is False


def test_parse_pull_request_reads_ci_run_started():
    node = _pr_node(
        1,
        commits={
            "nodes": [
                {"commit": {"oid": "sha1", "status": {"context": None, "ciRunStarted": {"state": "SUCCESS"}}}}
            ]
        },
    )

    assert parse_pull_request(node).ci_run_started_state == "success"


def test_read_head_status_reads_ci_run_started(client):
    client.rest_get.return_value = [{"context": CI_RUN_STARTED_CONTEXT, "state": "success"}]
    pr = dataclasses.replace(parse_pull_request(_pr_node(1)), head_status_unread=True)

    assert read_head_status(client, REPO, pr).ci_run_started_state == "success"


def test_parse_pull_request_reads_the_ci_passed_description():
    node = _pr_node(
        1,
        commits={
            "nodes": [
                {
                    "commit": {
                        "oid": "sha1",
                        "status": {
                            "context": None,
                            "ciPassed": {"state": "SUCCESS", "description": CI_PASSED_PROJECT_DESCRIPTION},
                        },
                    }
                }
            ]
        },
    )

    assert parse_pull_request(node).ci_passed_description == CI_PASSED_PROJECT_DESCRIPTION


def test_read_head_status_reads_the_ci_passed_description(client):
    client.rest_get.return_value = [
        {"context": CI_PASSED_CONTEXT, "state": "success", "description": CI_PASSED_PROJECT_DESCRIPTION}
    ]
    pr = dataclasses.replace(parse_pull_request(_pr_node(1)), head_status_unread=True)

    assert read_head_status(client, REPO, pr).ci_passed_description == CI_PASSED_PROJECT_DESCRIPTION


def _branch_run(created_at: str, head_repo: str = "someone/airflow") -> dict:
    return {"created_at": created_at, "head_repository": {"full_name": head_repo}}


def _find_ci_run_since(client, since=datetime(2026, 11, 1, tzinfo=UTC)):
    return find_ci_run_since(
        client, REPO, head_repo="Someone/airflow", head_ref="my/change", head_sha="sha1", since=since
    )


@pytest.mark.parametrize(
    ("runs", "expected"),
    [
        pytest.param(
            [_branch_run("2026-11-02T10:00:00Z"), _branch_run("2026-11-03T10:00:00Z")],
            datetime(2026, 11, 3, 10, tzinfo=UTC),
            id="latest-run",
        ),
        pytest.param([_branch_run("2026-11-02T10:00:00Z", "other/airflow")], None, id="other-fork"),
        pytest.param([], None, id="no-run"),
    ],
)
def test_find_ci_run_since(client, runs, expected):
    client.rest_get.return_value = {"workflow_runs": runs}

    assert _find_ci_run_since(client) == expected
    client.rest_get.assert_called_once_with(
        f"repos/{REPO}/actions/workflows/ci-amd.yml/runs?event=pull_request&branch=my%2Fchange"
        "&head_sha=sha1&created=%3E%3D2026-11-01T00%3A00%3A00Z&per_page=100"
    )


def test_find_ci_run_since_converts_the_join_instant_to_utc(client):
    client.rest_get.return_value = {"workflow_runs": []}

    _find_ci_run_since(client, since=datetime(2026, 11, 1, 10, tzinfo=timezone(timedelta(hours=2))))

    assert "created=%3E%3D2026-11-01T08%3A00%3A00Z" in client.rest_get.call_args.args[0]


@pytest.mark.parametrize(
    ("author", "created_at"),
    [
        pytest.param("someone", datetime(2026, 10, 1, tzinfo=UTC), id="not-a-pilot"),
        pytest.param("pilot-user", datetime(2026, 11, 1, tzinfo=UTC), id="created-after-joining"),
    ],
)
def test_read_ci_run_at_only_reads_for_older_pilot_pull_requests(client, author, created_at):
    config = GateConfig(pilot={"pilot-user": datetime(2026, 11, 1, tzinfo=UTC)})

    assert (
        read_ci_run_at(
            client,
            REPO,
            config,
            author=author,
            created_at=created_at,
            head_repo="someone/airflow",
            head_ref="branch",
            head_sha="sha1",
        )
        is None
    )
    client.rest_get.assert_not_called()


def _project_node(number, *, status=None, suites=(), oid=None):
    return {
        "number": number,
        "headRefOid": f"sha{number}",
        "commits": {
            "nodes": [
                {
                    "commit": {
                        "oid": oid or f"sha{number}",
                        "status": {"context": {"state": status}} if status else None,
                        "checkSuites": {"nodes": list(suites)},
                    }
                }
            ]
        },
    }


def _suite(
    run_id,
    *,
    created="2026-11-10T10:00:00Z",
    event="pull_request",
    path=".github/workflows/ci-amd.yml",
    conclusion=None,
):
    return {
        "createdAt": created,
        "conclusion": conclusion,
        "checkRuns": {
            "nodes": [
                {
                    "name": "Fork CI gate",
                    "conclusion": "SUCCESS",
                    "status": "COMPLETED",
                },
                {
                    "name": "Build info",
                    "conclusion": "SUCCESS",
                    "status": "COMPLETED",
                },
            ]
        },
        "workflowRun": {
            "url": f"https://github.com/apache/airflow/actions/runs/{run_id}",
            "event": event,
            "workflow": {"resourcePath": path},
        },
    }


def _run_json(run_id, workflow_file="ci-amd.yml", *, path=None, conclusion=None):
    return {
        "id": run_id,
        "html_url": f"https://github.com/apache/airflow/actions/runs/{run_id}",
        "path": path or f".github/workflows/{workflow_file}",
        "status": "completed" if conclusion else "in_progress",
        "conclusion": conclusion,
    }


@pytest.mark.parametrize(
    ("node", "expected"),
    [
        pytest.param(
            _project_node(1, suites=[_suite(7), _suite(8, created="2026-11-10T11:00:00Z")]),
            "https://github.com/apache/airflow/actions/runs/8",
            id="latest-run",
        ),
        pytest.param(_project_node(1, status="SUCCESS", suites=[_suite(7)]), None, id="already-reported"),
        pytest.param(
            _project_node(1, status="PENDING", suites=[_suite(7)]),
            "https://github.com/apache/airflow/actions/runs/7",
            id="pending-is-replaced",
        ),
        pytest.param(_project_node(1), None, id="no-run-yet"),
        pytest.param(
            _project_node(
                1, suites=[_suite(7, event="push"), _suite(8, path=".github/workflows/codeql.yml")]
            ),
            None,
            id="other-runs-only",
        ),
        pytest.param(
            _project_node(
                1,
                suites=[
                    _suite(7, path=".github/workflows/airflow-ctl-tests.yml"),
                    _suite(8, path=".github/workflows/codeql.yml", created="2026-11-10T11:00:00Z"),
                ],
            ),
            "https://github.com/apache/airflow/actions/runs/7",
            id="airflow-ctl-release-branch",
        ),
        pytest.param(
            _project_node(1, suites=[_suite(7, path=".github/workflows/ci-amd-arm.yml")]),
            "https://github.com/apache/airflow/actions/runs/7",
            id="release-branch-without-ci-amd",
        ),
        pytest.param(
            _project_node(1, suites=[_suite(7, path=".github/workflows/ci.yml")]),
            "https://github.com/apache/airflow/actions/runs/7",
            id="v2-or-providers-release-branch",
        ),
        pytest.param(
            _project_node(1, suites=[_suite(7, conclusion="ACTION_REQUIRED")]),
            None,
            id="waiting-for-approval",
        ),
        pytest.param(_project_node(1, suites=[_suite(7)], oid="other"), None, id="not-the-head"),
    ],
)
def test_find_project_ci_run_url(node, expected):
    assert find_project_ci_run_url(node) == expected


@pytest.mark.parametrize(
    ("statuses", "runs", "expected"),
    [
        pytest.param([], [_run_json(9)], "https://github.com/apache/airflow/actions/runs/9", id="run-found"),
        pytest.param(
            [],
            [
                _run_json(9, path=".github/workflows/codeql-analysis.yml"),
                _run_json(8, "airflow-ctl-tests.yml"),
            ],
            "https://github.com/apache/airflow/actions/runs/8",
            id="airflow-ctl-release-branch",
        ),
        pytest.param(
            [],
            [_run_json(9, "ci-amd-arm.yml")],
            "https://github.com/apache/airflow/actions/runs/9",
            id="release-branch-without-ci-amd",
        ),
        pytest.param(
            [],
            [_run_json(9, "ci.yml")],
            "https://github.com/apache/airflow/actions/runs/9",
            id="v2-or-providers-release-branch",
        ),
        pytest.param(
            [{"context": CI_RUN_STARTED_CONTEXT, "state": "success"}],
            [_run_json(9)],
            None,
            id="already-reported",
        ),
        pytest.param([], [_run_json(9, conclusion="action_required")], None, id="waiting-for-approval"),
        pytest.param(
            [], [_run_json(9, path=".github/workflows/codeql-analysis.yml")], None, id="other-runs-only"
        ),
        pytest.param([], [], None, id="no-run-yet"),
    ],
)
def test_read_project_ci_run_url(client, statuses, runs, expected):
    def rest_get(path, paginate=False, items_key=None):
        if path == f"repos/{REPO}/commits/sha1/status?per_page=100":
            assert (paginate, items_key) == (True, "statuses")
            return statuses
        assert path == f"repos/{REPO}/actions/runs?event=pull_request&head_sha=sha1&per_page=100"
        return {"workflow_runs": runs}

    client.rest_get.side_effect = rest_get
    client.get_run_jobs.return_value = [_job("Build info", "success")]

    assert read_project_ci_run_url(client, REPO, "sha1") == expected


def test_report_project_ci_runs_started_reads_a_head_commit_the_search_did_not_list(client):
    client.get_run_jobs.return_value = [_job("Build info", "success")]
    client.graphql.return_value = _search_result(_project_node(1, suites=[_suite(7)], oid="older"))
    client.rest_get.side_effect = [
        [],
        {"workflow_runs": [_run_json(9)]},
    ]

    assert report_project_ci_runs_started(client, repo=REPO, skip=set()) == [1]
    assert client.set_status.call_args.args[:4] == (
        1,
        "sha1",
        "success",
        "https://github.com/apache/airflow/actions/runs/9",
    )


def test_report_project_ci_runs_started_skips_gated_pull_requests_and_keeps_to_the_budget(client):
    client.graphql.return_value = _search_result(
        _project_node(1, suites=[_suite(1)]),
        _project_node(2, suites=[_suite(2)]),
        _project_node(3),
        _project_node(4, suites=[_suite(4)]),
        _project_node(5, suites=[_suite(5)]),
    )

    client.rest_get.side_effect = lambda path, **kwargs: (
        []
        if "/status?per_page=100" in path
        else {"workflow_runs": [_run_json(int(path.split("head_sha=sha")[1].split("&")[0]))]}
    )
    client.get_run_jobs.return_value = [_job("Build info", "success")]
    reported = report_project_ci_runs_started(client, repo=REPO, skip={2}, budget=2)

    assert reported == [1, 4]
    assert client.set_status.call_args_list == [
        mock.call(
            number,
            f"sha{number}",
            "success",
            f"https://github.com/apache/airflow/actions/runs/{number}",
            CI_RUN_STARTED_PROJECT_DESCRIPTION,
            context=CI_RUN_STARTED_CONTEXT,
        )
        for number in (1, 4)
    ]
    assert client.graphql.call_args.args[1]["q"] == (
        f'repo:{REPO} is:pr is:open -label:"fork ci required" sort:updated-desc'
    )


def test_discover_labels_pilot_pull_requests_while_disabled(client):
    config = GateConfig(enabled=False, pilot={"pilot-user": datetime(2026, 11, 1, tzinfo=UTC)})
    new = {**_pr_node(1), "author": {"login": "pilot-user"}, "labels": {"nodes": []}}
    old = {**_pr_node(2), "author": {"login": "pilot-user"}, "createdAt": "2026-10-20T00:00:00Z"}
    other = {**_pr_node(3), "labels": {"nodes": []}}
    client.graphql.side_effect = [_search_result(new, old, other), _search_result()]

    client.rest_get.return_value = {"workflow_runs": []}
    configs = BaseGateConfigs(client, repo=REPO, default_branch="main", default_config=config)

    discovery = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[])

    assert discovery.labelled == [1]
    client.add_labels.assert_called_once_with(1, ["fork ci required"])
    client.rest_get.assert_called_once_with(
        f"repos/{REPO}/actions/workflows/ci-amd.yml/runs?event=pull_request&branch=branch-2"
        "&head_sha=sha2&created=%3E%3D2026-11-01T00%3A00%3A00Z&per_page=100"
    )


def test_discover_labels_an_older_pilot_pull_request_after_a_run_since_joining(client):
    config = GateConfig(enabled=False, pilot={"pilot-user": datetime(2026, 11, 1, tzinfo=UTC)})
    old = {
        **_pr_node(2),
        "author": {"login": "pilot-user"},
        "createdAt": "2026-10-20T00:00:00Z",
        "labels": {"nodes": []},
    }
    client.graphql.side_effect = [_search_result(old), _search_result()]
    client.rest_get.return_value = {
        "workflow_runs": [_branch_run("2026-11-02T10:00:00Z", "someone/my-airflow")]
    }
    configs = BaseGateConfigs(client, repo=REPO, default_branch="main", default_config=config)

    discovery = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[])

    assert discovery.labelled == [2]
    client.add_labels.assert_called_once_with(2, ["fork ci required"])


def _rest_pull(number, updated_at="2026-11-10T11:59:00Z", labels=()):
    return {"number": number, "updated_at": updated_at, "labels": [{"name": name} for name in labels]}


def test_find_unindexed_pull_requests(client):
    client.rest_get.return_value = [
        _rest_pull(1),
        _rest_pull(2),
        _rest_pull(3, labels=["fork ci required"]),
        _rest_pull(4, updated_at="2026-11-09T11:00:00Z"),
    ]

    unindexed = find_unindexed_pull_requests(client, REPO, since=NOW - timedelta(hours=24), listed={2})

    assert unindexed == [1]
    client.rest_get.assert_called_once_with(
        f"repos/{REPO}/pulls?state=open&sort=updated&direction=desc&per_page=30"
    )


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.fetch_open_pull_requests", autospec=True)
def test_discover_labels_pull_requests_the_search_does_not_list_yet(mock_fetch, mock_find_unindexed, client):
    new = {**_pr_node(7), "labels": {"nodes": []}}
    labelled_meanwhile = _pr_node(8)
    client.graphql.side_effect = [_search_result(), _search_result()]
    mock_find_unindexed.return_value = [7, 8]
    mock_fetch.return_value = [new, labelled_meanwhile]
    configs = BaseGateConfigs(
        client, repo=REPO, default_branch="main", default_config=GateConfig(enabled=True)
    )

    discovery = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[])

    assert discovery.labelled == [7]
    client.add_labels.assert_called_once_with(7, ["fork ci required"])
    mock_find_unindexed.assert_called_once_with(client, REPO, since=NOW - timedelta(hours=24), listed=set())
    mock_fetch.assert_called_once_with(client, [7, 8], repo=REPO)


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.report_orphaned_ci_passed", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.fetch_open_pull_requests", autospec=True)
def test_discover_reads_ci_passed_of_an_unindexed_pull_request_from_its_commit(
    mock_fetch, mock_report, mock_find_unindexed, client
):
    ci_passed = {"state": "PENDING", "description": "x"}
    fork_status = {"state": "SUCCESS", "description": "y", "targetUrl": "url", "createdAt": "time"}
    left_fork_ci = {
        **_pr_node(7),
        "labels": {"nodes": []},
        "commits": {
            "nodes": [{"commit": {"oid": "sha7", "status": {"context": fork_status, "ciPassed": ci_passed}}}]
        },
    }
    client.graphql.side_effect = [_search_result(), _search_result()]
    mock_find_unindexed.return_value = [7]
    mock_fetch.return_value = [left_fork_ci]
    configs = BaseGateConfigs(
        client, repo=REPO, default_branch="main", default_config=GateConfig(enabled=False)
    )

    discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[])

    assert mock_report.call_args.args[2]["commits"] == {
        "nodes": [{"commit": {"oid": "sha7", "status": {"context": ci_passed, "forkStatus": fork_status}}}]
    }


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.is_project_ci_rerun_authorized", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.fetch_open_pull_requests", autospec=True)
def test_discover_does_not_gate_again_an_unindexed_pull_request_released_to_project_ci(
    mock_fetch, mock_authorize, mock_find_unindexed, client
):
    from airflow_breeze.utils.fork_ci_messages import TurnCase, status_description

    released = _pr_node(
        1,
        labels={"nodes": [{"name": "use project ci"}]},
        timelineItems={"nodes": [], "pageInfo": {"hasPreviousPage": False}},
        commits={
            "nodes": [
                {
                    "commit": {
                        "oid": "sha1",
                        "status": {
                            "context": {
                                "state": "SUCCESS",
                                "createdAt": "2026-11-15T12:00:00Z",
                                "description": status_description(TurnCase("released")),
                                "targetUrl": f"https://github.com/{REPO}/pull/1/checks",
                            },
                            "ciPassed": None,
                            "ciRunStarted": None,
                        },
                    }
                }
            ]
        },
    )
    client.graphql.side_effect = [_search_result(), _search_result()]
    mock_find_unindexed.return_value = [1]
    mock_fetch.return_value = [released]
    mock_authorize.return_value = True
    configs = BaseGateConfigs(
        client,
        repo=REPO,
        default_branch="main",
        default_config=GateConfig(enabled=True, enabled_since=datetime(2026, 10, 1, tzinfo=UTC)),
    )

    discovery = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[])

    assert discovery.labelled == []
    client.add_labels.assert_not_called()


def test_discover_leaves_pull_requests_it_cannot_list_to_the_next_run(mock_find_unindexed, client):
    client.graphql.side_effect = [_search_result({**_pr_node(1), "labels": {"nodes": []}}), _search_result()]
    mock_find_unindexed.side_effect = GitHubError("gh api failed: HTTP 502")
    configs = BaseGateConfigs(
        client, repo=REPO, default_branch="main", default_config=GateConfig(enabled=True)
    )

    discovery = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[])

    assert discovery.labelled == [1]


def _ci_passed_commit(state, description, oid="sha1"):
    return {
        "nodes": [
            {"commit": {"oid": oid, "status": {"context": {"state": state, "description": description}}}}
        ]
    }


@pytest.mark.parametrize(
    ("enabled", "state", "description", "passed_url", "expected_written"),
    [
        pytest.param(
            False,
            "PENDING",
            CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
            PROJECT_PASSED_URL,
            [1],
            id="ungated-waiting-project-ci-passed",
        ),
        pytest.param(
            False, "PENDING", FORK_CI_PASSED_DESCRIPTION, PROJECT_PASSED_URL, [1], id="ungated-fork-status"
        ),
        pytest.param(
            False, "PENDING", CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION, None, [], id="ungated-not-passed"
        ),
        pytest.param(
            False, "SUCCESS", FORK_CI_PASSED_DESCRIPTION, PROJECT_PASSED_URL, [], id="already-success"
        ),
        pytest.param(False, "PENDING", "someone else", PROJECT_PASSED_URL, [], id="foreign-status"),
        pytest.param(
            True,
            "PENDING",
            CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
            PROJECT_PASSED_URL,
            [],
            id="gated-is-left-to-the-fork-flow",
        ),
    ],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.read_project_ci_passed_url", autospec=True)
def test_discover_posts_project_ci_success_for_an_ungated_pull_request_with_a_stale_status(
    mock_read, client, enabled, state, description, passed_url, expected_written
):
    config = GateConfig(enabled=enabled, enabled_since=datetime(2026, 10, 1, tzinfo=UTC))
    node = {**_pr_node(1), "labels": {"nodes": []}, "commits": _ci_passed_commit(state, description)}
    node["headRefOid"] = "sha1"
    mock_read.return_value = passed_url
    client.graphql.side_effect = [_search_result(node), _search_result()]
    configs = BaseGateConfigs(client, repo=REPO, default_branch="main", default_config=config)

    written = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[]).ci_passed_written

    assert written == expected_written
    if expected_written:
        client.set_status.assert_called_once_with(
            1, "sha1", "success", PROJECT_PASSED_URL, CI_PASSED_PROJECT_DESCRIPTION, context=CI_PASSED_CONTEXT
        )
    else:
        client.set_status.assert_not_called()


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.read_project_ci_passed_url", autospec=True)
@mock.patch(
    "airflow_breeze.utils.fork_ci_reconcile.is_project_ci_rerun_authorized", autospec=True, return_value=True
)
def test_discover_routes_early_authorized_project_ci_to_reconciliation(mock_authorized, mock_read, client):
    config = GateConfig(enabled=True, enabled_since=datetime(2026, 10, 1, tzinfo=UTC))
    node = {
        **_pr_node(1),
        "headRefOid": "sha1",
        "labels": {"nodes": [{"name": "use project ci"}]},
        "commits": _ci_passed_commit("PENDING", CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION),
    }
    mock_read.return_value = PROJECT_PASSED_URL
    client.graphql.side_effect = [_search_result(node), _search_result()]
    configs = BaseGateConfigs(client, repo=REPO, default_branch="main", default_config=config)

    discovery = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[])

    assert discovery.labelled == [1]
    assert discovery.ci_passed_written == []
    client.add_labels.assert_called_once_with(1, ["fork ci required"])
    client.remove_label.assert_not_called()
    client.approve_run.assert_not_called()
    client.set_status.assert_not_called()


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.read_project_ci_passed_url", autospec=True)
def test_discover_recovers_a_status_on_a_base_branch_without_the_gate(mock_read, client):
    configs = mock.create_autospec(BaseGateConfigs, instance=True)
    configs.get.return_value = None
    node = {
        **_pr_node(1),
        "headRefOid": "sha1",
        "labels": {"nodes": []},
        "commits": _ci_passed_commit("PENDING", CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION),
    }
    mock_read.return_value = PROJECT_PASSED_URL
    client.graphql.side_effect = [_search_result(node), _search_result()]

    written = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[]).ci_passed_written

    assert written == [1]
    client.add_labels.assert_not_called()


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.MAX_PROJECT_CI_PASSED_PER_RUN", 2)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.read_project_ci_passed_url", autospec=True)
def test_discover_recovers_the_status_of_a_pull_request_both_searches_list_once(mock_read, client):
    configs = mock.create_autospec(BaseGateConfigs, instance=True)
    configs.get.return_value = None
    listed_twice, listed_once = (
        {
            **_pr_node(number),
            "headRefOid": f"sha{number}",
            "labels": {"nodes": [{"name": "use fork ci"}]},
            "commits": _ci_passed_commit("PENDING", CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION, f"sha{number}"),
        }
        for number in (1, 2)
    )
    mock_read.return_value = PROJECT_PASSED_URL
    client.graphql.side_effect = [_search_result(listed_twice), _search_result(listed_twice, listed_once)]

    written = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[]).ci_passed_written

    assert written == [1, 2]
    assert [call.args[:3] for call in client.set_status.call_args_list] == [
        (1, "sha1", "success"),
        (2, "sha2", "success"),
    ]


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.read_project_ci_passed_url", autospec=True)
def test_discover_reads_the_status_of_a_head_commit_the_search_did_not_list(mock_read, client):
    config = GateConfig(enabled=False)
    node = {
        **_pr_node(1),
        "headRefOid": "sha1",
        "labels": {"nodes": []},
        "commits": _ci_passed_commit("SUCCESS", FORK_CI_PASSED_DESCRIPTION, oid="older"),
    }
    mock_read.return_value = PROJECT_PASSED_URL
    client.graphql.side_effect = [_search_result(node), _search_result()]
    client.rest_get.return_value = [
        {
            "context": CI_PASSED_CONTEXT,
            "state": "pending",
            "description": CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
        }
    ]
    configs = BaseGateConfigs(client, repo=REPO, default_branch="main", default_config=config)

    written = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=[]).ci_passed_written

    assert written == [1]
    mock_read.assert_called_once_with(client, REPO, "sha1")


def test_discover_keeps_going_when_the_project_ci_lookup_of_one_pull_request_fails(client):
    config = GateConfig(enabled=False)
    nodes = [
        {
            **_pr_node(n),
            "headRefOid": f"sha{n}",
            "labels": {"nodes": []},
            "commits": _ci_passed_commit("PENDING", CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION, f"sha{n}"),
        }
        for n in (1, 2)
    ]
    client.graphql.side_effect = [_search_result(*nodes), _search_result()]
    client.rest_get.side_effect = [GitHubError("HTTP 502"), {"workflow_runs": []}]
    configs = BaseGateConfigs(client, repo=REPO, default_branch="main", default_config=config)
    unknown: list[tuple[int, str]] = []

    discover_by_search(client, configs, repo=REPO, now=NOW, unknown=unknown)

    assert unknown == [(1, "`CI passed` not updated: GitHubError: HTTP 502")]
    assert client.rest_get.call_count == 2


def _contents(files: dict[tuple[str, str], str]):
    def rest_get(path, paginate=False, items_key=None):
        name, ref = path.removeprefix(f"repos/{REPO}/contents/").split("?ref=")
        if (name, ref) not in files:
            raise GitHubError("gh api failed: HTTP 404: Not Found")
        return {"content": base64.b64encode(files[name, ref].encode()).decode()}

    return rest_get


GATE_FILES = (".github/fork-ci-gate.toml", "dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py")


@pytest.mark.parametrize(
    ("files", "expected"),
    [
        pytest.param({}, None, id="no-gate"),
        pytest.param(
            {(GATE_FILES[0], "v3-1-test"): "enabled = false\n", (GATE_FILES[1], "v3-1-test"): "# gate\n"},
            GateConfig(enabled=False),
            id="gate",
        ),
    ],
)
def test_base_gate_configs_read_the_base_branch(client, files, expected):
    client.rest_get.side_effect = _contents(files)
    configs = BaseGateConfigs(client, repo=REPO, default_branch="main", default_config=CONFIG)

    assert configs.get("main") is CONFIG
    assert configs.get("v3-1-test") == expected
    assert configs.get("v3-1-test") == expected
    assert client.rest_get.call_count == 2


def test_base_gate_configs_reject_a_half_gate(client):
    client.rest_get.side_effect = _contents({(GATE_FILES[1], "v3-1-test"): "# gate\n"})
    configs = BaseGateConfigs(client, repo=REPO, default_branch="main", default_config=CONFIG)

    with pytest.raises(ValueError, match="only one of"):
        configs.get("v3-1-test")


def test_discover_skips_base_branches_without_the_gate(client):
    ungated = _pr_node(1, baseRefName="v2-10-test", labels={"nodes": []})
    half_gated = _pr_node(2, baseRefName="v3-1-test", labels={"nodes": []})
    client.graphql.side_effect = [_search_result(ungated, half_gated), _search_result()]
    client.rest_get.side_effect = _contents({(GATE_FILES[1], "v3-1-test"): "# gate\n"})
    configs = BaseGateConfigs(client, repo=REPO, default_branch="main", default_config=CONFIG)
    unknown: list[tuple[int, str]] = []

    assert discover_by_search(client, configs, repo=REPO, now=NOW, unknown=unknown) == ([], [])
    client.add_labels.assert_not_called()
    assert [number for number, _ in unknown] == [2]


def test_fork_observations_use_the_fork_name_and_latest_suite(client):
    pr = parse_pull_request(_pr_node(1))
    client.graphql.return_value = {
        "pr0": {
            "object": {
                "checkSuites": {
                    "nodes": [
                        {
                            "createdAt": "2026-11-01T00:00:00Z",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "workflowRun": {
                                "url": "old",
                                "event": "push",
                                "workflow": {"resourcePath": "/x/ci-amd.yml"},
                            },
                        },
                        {
                            "createdAt": "2026-11-02T00:00:00Z",
                            "updatedAt": "2026-11-02T00:40:00Z",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "workflowRun": {
                                "databaseId": 77,
                                "runAttempt": 2,
                                "url": "new",
                                "event": "push",
                                "workflow": {"resourcePath": "/x/ci-amd.yml"},
                            },
                        },
                        {
                            "createdAt": "2026-11-03T00:00:00Z",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "workflowRun": {
                                "url": "other",
                                "event": "push",
                                "workflow": {"resourcePath": "/x/codeql.yml"},
                            },
                        },
                        {
                            "createdAt": "2026-11-04T00:00:00Z",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "workflowRun": {
                                "url": "fork-internal-pull-request",
                                "event": "pull_request",
                                "workflow": {"resourcePath": "/x/ci-amd.yml"},
                            },
                        },
                    ]
                }
            }
        }
    }

    observations = fetch_fork_observations(client, [pr])

    assert observations[1] == ForkObservation(
        suite_status="COMPLETED",
        suite_conclusion="SUCCESS",
        run_url="new",
        run_id=77,
        run_attempt=2,
        completed_at=datetime(2026, 11, 2, 0, 40, tzinfo=UTC),
    )
    assert client.graphql.call_args.args[1] == {"o0": "someone", "n0": "my-airflow", "s0": "sha1"}


def test_fetch_fork_observations_accepts_workflow_dispatch(client):
    pr = parse_pull_request(_pr_node(1, head_repo="someone/my-airflow", head_sha="sha1"))
    client.graphql.return_value = {
        "pr0": {
            "object": {
                "checkSuites": {
                    "nodes": [
                        {
                            "createdAt": "2026-11-02T00:00:00Z",
                            "updatedAt": "2026-11-02T00:40:00Z",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "workflowRun": {
                                "databaseId": 88,
                                "runAttempt": 1,
                                "url": "dispatch-run",
                                "event": "workflow_dispatch",
                                "workflow": {"resourcePath": "/x/ci-amd.yml"},
                            },
                        },
                    ]
                }
            }
        }
    }

    observations = fetch_fork_observations(client, [pr])

    assert observations[1] == ForkObservation(
        suite_status="COMPLETED",
        suite_conclusion="SUCCESS",
        run_url="dispatch-run",
        run_id=88,
        run_attempt=1,
        completed_at=datetime(2026, 11, 2, 0, 40, tzinfo=UTC),
    )


def test_state_comment_is_found_beyond_the_first_page(client):
    marker = _marker("running")
    first_page = {
        "pageInfo": {"hasNextPage": True, "endCursor": "c1"},
        "nodes": [{"databaseId": 1, "body": "hello", "author": {"login": "someone"}}],
    }
    pr = parse_pull_request(_pr_node(1, comments=first_page))
    assert pr.comments_cursor == "c1"
    client.graphql.side_effect = [
        {
            "repository": {
                "pullRequest": {
                    "comments": {
                        "pageInfo": {"hasNextPage": True, "endCursor": "c2"},
                        "nodes": [{"databaseId": 2, "body": "more", "author": {"login": "other"}}],
                    }
                }
            }
        },
        {
            "repository": {
                "pullRequest": {
                    "comments": {
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                        "nodes": [
                            {
                                "databaseId": 3,
                                "body": render_marker(marker),
                                "author": {"login": "github-actions"},
                            }
                        ],
                    }
                }
            }
        },
    ]

    found = find_state_comment(client, REPO, pr)

    assert found.marker == marker
    assert found.marker_comment_id == 3
    assert found.comments_cursor is None
    assert [c.args[1]["cursor"] for c in client.graphql.call_args_list] == ["c1", "c2"]


def test_search_asks_for_smaller_pages_while_github_times_out(client):
    timeout = GitHubError("gh api graphql still failing after 4 attempts: gh: HTTP 504")
    client.graphql.side_effect = [
        timeout,
        timeout,
        {"search": {"pageInfo": {"hasNextPage": True, "endCursor": "c1"}, "nodes": [{"number": 1}]}},
        _search_result({"number": 2}),
        _search_result({"number": 3}),
    ]

    nodes = list(search_discovery_candidates(client, repo=REPO, now=NOW))

    assert [node["number"] for node in nodes] == [1, 2, 3]
    assert [
        (c.args[1].get("first"), c.args[1]["cursor"], "$first: Int = 100" in c.args[0])
        for c in client.graphql.call_args_list
    ] == [(None, None, True), (25, None, True), (10, None, True), (10, "c1", True), (None, None, True)]


@pytest.mark.parametrize(
    ("errors", "expected_calls"),
    [
        pytest.param(
            ["gh api graphql failed: Could not resolve to a Repository"], 1, id="not-a-server-error"
        ),
        pytest.param(["gh: HTTP 504"] * 3, 3, id="smallest-page-fails-too"),
    ],
)
def test_search_gives_up(client, errors, expected_calls):
    client.graphql.side_effect = [GitHubError(error) for error in errors]

    with pytest.raises(GitHubError):
        list(search_discovery_candidates(client, repo=REPO, now=NOW))

    assert client.graphql.call_count == expected_calls


def test_unreadable_fork_is_an_error_observation(client):
    client.graphql.return_value = {"pr0": None}

    observations = fetch_fork_observations(client, [parse_pull_request(_pr_node(1))])

    assert observations[1].error == "fork someone/my-airflow is not readable"


@pytest.mark.parametrize(
    ("side_effect", "expected"),
    [
        pytest.param([{"state": "disabled_fork"}], "disabled_fork", id="state"),
        pytest.param(GitHubError("gh api failed: HTTP 404: Not Found"), "missing", id="missing"),
    ],
)
def test_fetch_workflow_state(client, side_effect, expected):
    client.rest_get.side_effect = side_effect

    assert fetch_workflow_state(client, "someone/airflow") == expected


def test_run_reconcile_isolates_failures_and_reports_them(client, tmp_path):
    output = tmp_path / "slack-message.json"
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1), _pr_node(2, isDraft=False)),
        _search_result(),
        {"pr0": {"object": None}, "pr1": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, paginate=False, items_key=None):
        if path == "repos/someone/my-airflow/actions/workflows/ci-amd.yml":
            return {"state": "disabled_fork"}
        if path == f"repos/{REPO}/pulls/1/files?per_page=100":
            raise GitHubError("gh api failed: HTTP 500")
        if path.endswith("/files?per_page=100"):
            return []
        if path.startswith(f"repos/{REPO}/pulls/"):
            return {"head": {"sha": f"sha{path.rsplit('/', 1)[1]}"}, "base": {"ref": "main"}}
        raise AssertionError(path)

    client.rest_get.side_effect = rest_get

    draft_changes_file = tmp_path / "draft-changes.json"

    has_alerts = run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=output,
        workflows_dir=tmp_path,
        draft_changes_file=draft_changes_file,
    )

    assert has_alerts is True
    assert json.loads(draft_changes_file.read_text()) == [
        {"number": 2, "node_id": "PR_2", "draft": True, "release": False}
    ]
    payload = json.loads(output.read_text())
    assert payload["channel"] == "internal-airflow-ci-cd"
    assert payload["unfurl_links"] is False
    assert payload["unfurl_media"] is False
    text = "\n".join(block["text"]["text"] for block in payload["blocks"])
    assert "|#1>: GitHubError: gh api failed: HTTP 500" in text
    assert "#2" not in text
    client.set_status.assert_called_once()
    assert client.set_status.call_args.args[:3] == (2, "sha2", "error")


def test_run_reconcile_rereads_workflow_state_while_awaiting_push(client, tmp_path):
    marker_comment = {
        "databaseId": 5,
        "body": render_marker(_marker("awaiting_push", sha="sha1")),
        "author": {"login": "github-actions"},
    }
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1, comments={"nodes": [marker_comment]})),
        _search_result(),
        {"pr0": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, paginate=False, items_key=None):
        if path == "repos/someone/my-airflow/actions/workflows/ci-amd.yml":
            return {"state": "disabled_manually"}
        if path.endswith("/files?per_page=100"):
            return []
        if path.startswith(f"repos/{REPO}/pulls/"):
            return {"head": {"sha": "sha1"}, "base": {"ref": "main"}}
        raise AssertionError(path)

    client.rest_get.side_effect = rest_get

    run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )

    assert client.set_status.call_args.args[:3] == (1, "sha1", "error")
    assert "Author's turn: enable CI in your fork again" in client.create_comment.call_args.args[1]


def test_run_reconcile_lists_the_files_once_for_both_checks(client, tmp_path):
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1, isDraft=False)),
        _search_result(),
        {"pr0": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    listed = []

    def rest_get(path, paginate=False, items_key=None):
        if path == "repos/someone/my-airflow/actions/workflows/ci-amd.yml":
            return {"state": "disabled_fork"}
        if path.endswith("/files?per_page=100"):
            listed.append(path)
            return [{"filename": ".github/workflows/codeql-analysis.yml"}]
        if path.startswith(f"repos/{REPO}/pulls/"):
            return {"head": {"sha": "sha1"}, "base": {"ref": "main"}}
        raise AssertionError(path)

    client.rest_get.side_effect = rest_get

    run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )

    assert listed == [f"repos/{REPO}/pulls/1/files?per_page=100"]
    written = [c.args for c in client.set_status.call_args_list]
    assert (
        1,
        "sha1",
        "pending",
        f"https://github.com/{REPO}/pull/1/files",
        NEEDS_PROJECT_CI_STATUS[2],
    ) in written
    assert (
        1,
        "sha1",
        "failure",
        f"https://github.com/{REPO}/pull/1/files",
        CI_PASSED_CHANGES_CI_DESCRIPTION,
    ) in written
    client.add_labels.assert_called_once_with(1, ["needs project ci"])
    assert "- `.github/workflows/codeql-analysis.yml`" in client.create_comment.call_args.args[1]


def _reconcile_with_unreadable_fork_workflow(client, tmp_path, *, changes_ci):
    marker = Marker(
        "running",
        "sha1",
        NOW - timedelta(hours=1),
        gate_checked=True,
        changes_ci=changes_ci,
        ci_files=(".github/workflows/ci.yml",) if changes_ci else None,
    )
    marker_comment = {"databaseId": 5, "body": render_marker(marker), "author": {"login": "github-actions"}}
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1, isDraft=False, comments={"nodes": [marker_comment]})),
        _search_result(),
        {"pr0": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, paginate=False, items_key=None):
        if path == "repos/someone/my-airflow/actions/workflows/ci-amd.yml":
            raise GitHubError("gh api failed: HTTP 502")
        raise AssertionError(path)

    client.rest_get.side_effect = rest_get
    output = tmp_path / "s.json"
    run_reconcile(client, CONFIG, now=NOW, run_url="https://run", output_file=output, workflows_dir=tmp_path)
    return output


def test_run_reconcile_labels_a_ci_change_whose_fork_workflow_is_not_readable(client, tmp_path):
    _reconcile_with_unreadable_fork_workflow(client, tmp_path, changes_ci=True)

    client.add_labels.assert_called_once_with(1, ["needs project ci"])
    written = [c.args[4] for c in client.set_status.call_args_list]
    assert NEEDS_PROJECT_CI_STATUS[2] in written
    assert CI_PASSED_CHANGES_CI_DESCRIPTION in written


def test_run_reconcile_reports_a_fork_workflow_that_is_not_readable(client, tmp_path):
    output = _reconcile_with_unreadable_fork_workflow(client, tmp_path, changes_ci=False)

    assert "fork someone/my-airflow is not readable: GitHubError: HTTP 502" in output.read_text()
    client.add_labels.assert_not_called()


@pytest.mark.parametrize(
    ("state", "deletes", "head_sha", "live_attempt", "live_error"),
    [
        pytest.param(ForkState.AWAITING_PUSH, True, "sha-old", 1, None, id="older-commit"),
        pytest.param(ForkState.AWAITING_PUSH, False, "sha1", 1, None, id="preserve-current-head"),
        pytest.param(ForkState.GATE_BYPASSED, False, "sha-old", 1, None, id="gate-bypassed"),
        pytest.param(
            ForkState.AWAITING_PUSH,
            False,
            "sha-old",
            2,
            None,
            id="concurrently-rerun",
        ),
        pytest.param(
            ForkState.AWAITING_PUSH,
            False,
            "sha-old",
            1,
            "HTTP 404: Not Found",
            id="missing-run",
        ),
        pytest.param(
            ForkState.AWAITING_PUSH,
            False,
            "sha-old",
            1,
            "HTTP 410: Gone",
            id="expired-run",
        ),
    ],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_deletes_gated_runs(
    mock_classify, client, tmp_path, state, deletes, head_sha, live_attempt, live_error
):
    mock_classify.return_value = Plan(state=state)
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(
            _pr_node(1, headRefName="my-change", headRepository={"nameWithOwner": "someone/airflow"})
        ),
        _search_result(),
        {"pr0": {"object": None}},
    ]
    client.rest_get_pages.side_effect = lambda path: [
        {
            "total_count": 1,
            "workflow_runs": [_run(7, minutes=1, sha=head_sha)] if "event=pull_request&" in path else [],
        }
    ]

    def rest_get(path, paginate=False, items_key=None):
        if path.endswith("/actions/workflows/ci-amd.yml"):
            return {"state": "active"}
        if "/compare/" in path:
            return {"files": [{"filename": "README.md"}]}
        if path.endswith("/actions/runs/7"):
            if live_error:
                raise GitHubError(live_error)
            return {
                "run_attempt": live_attempt,
                "status": "completed",
                "head_sha": head_sha,
            }
        raise AssertionError(path)

    client.rest_get.side_effect = rest_get
    client.get_run_jobs.return_value = GATED_JOBS
    (tmp_path / "ci-amd.yml").write_text("on: [pull_request]\n")

    run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )

    assert client.delete_run.call_args_list == ([mock.call(1, 7)] if deletes else [])


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.run_reconcile", autospec=True, return_value=True)
def test_command_writes_has_alerts_output(mock_run, tmp_path, monkeypatch):
    github_output = tmp_path / "github_output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(github_output))

    result = CliRunner().invoke(
        fork_ci_reconcile,
        [
            "--dry-run",
            "--output-file",
            str(tmp_path / "s.json"),
            "--reported-file",
            str(tmp_path / "reported.json"),
            "--draft-changes-file",
            str(tmp_path / "draft-changes.json"),
        ],
    )

    assert result.exit_code == 0, result.output
    assert github_output.read_text() == "has-alerts=true\n"
    github_client = mock_run.call_args.args[0]
    assert github_client.dry_run is True
    assert github_client.repo == "apache/airflow"
    assert mock_run.call_args.kwargs["reported_file"] == tmp_path / "reported.json"
    assert mock_run.call_args.kwargs["draft_changes_file"] == tmp_path / "draft-changes.json"


@pytest.mark.parametrize(
    ("total_count", "has_alerts"),
    [
        pytest.param(0, False, id="nothing-to-do"),
        pytest.param(1500, True, id="run-listing-truncated"),
    ],
)
def test_run_reconcile_without_gated_pull_requests(client, tmp_path, total_count, has_alerts):
    output = tmp_path / "slack-message.json"
    client.graphql.side_effect = [_search_result(), _search_result(), _search_result(), _search_result()]
    client.rest_get_pages.return_value = [{"total_count": total_count, "workflow_runs": []}]

    assert (
        run_reconcile(
            client, CONFIG, now=NOW, run_url="https://run", output_file=output, workflows_dir=tmp_path
        )
        is has_alerts
    )
    assert output.exists() is has_alerts
    if has_alerts:
        assert "*Incomplete:* only 0 of 1500" in output.read_text()


@pytest.mark.parametrize(
    "fails", [pytest.param(False, id="all-succeed"), pytest.param(True, id="status-fails")]
)
def test_fork_ci_required_is_removed_after_everything_else(client, fails):
    pr = _pr(is_draft=False, labels=("fork ci required", "use project ci"))
    plan, _, _ = _classify(pr, GREEN)
    calls = mock.Mock()
    client.remove_label.side_effect = lambda pr, label: calls("remove_label", label)
    client.set_status.side_effect = (
        GitHubError("gh api failed: HTTP 500") if fails else lambda *args, **kwargs: calls("set_status")
    )

    if fails:
        with pytest.raises(GitHubError):
            apply_plan(client, pr, plan)
        client.remove_label.assert_not_called()
    else:
        apply_plan(client, pr, plan)
        assert calls.call_args_list[-1] == mock.call("remove_label", "fork ci required")


@pytest.mark.parametrize(
    ("plan", "expected", "removes_fork_ci_required"),
    [
        pytest.param(
            Plan(draft=True, remove_labels=["fork ci required"]),
            DraftChange(42, "PR_node", draft=True),
            True,
            id="draft",
        ),
        pytest.param(Plan(draft=False), DraftChange(42, "PR_node", draft=False), False, id="undraft"),
        pytest.param(
            Plan(draft=False, remove_labels=["fork ci required"]),
            DraftChange(42, "PR_node", draft=False, release=True),
            False,
            id="undraft-on-release",
        ),
        pytest.param(Plan(), None, False, id="unchanged"),
    ],
)
def test_apply_plan_leaves_draft_changes_to_the_draft_state_job(
    client, plan, expected, removes_fork_ci_required
):
    assert apply_plan(client, _pr(), plan) == expected
    assert (mock.call(42, "fork ci required") in client.remove_label.call_args_list) is (
        removes_fork_ci_required
    )


def test_drop_reported_posts_each_item_once_while_it_persists(tmp_path):
    reported_file = tmp_path / "reported.json"

    def report(unknown=(), attention=(), notes=()):
        return drop_reported(
            reported_file, unknown=list(unknown), attention=list(attention), notes=list(notes)
        )

    assert report(unknown=[(1, "a")], notes=["n"]) == ([(1, "a")], [], ["n"])
    assert report(unknown=[(1, "a")], attention=[(2, "b")], notes=["n"]) == ([], [(2, "b")], [])
    assert report(attention=[(2, "b")]) == ([], [], [])
    assert report(unknown=[(1, "a")], attention=[(2, "b")]) == ([(1, "a")], [], [])


@pytest.mark.parametrize("content", [None, "not json", "[]"])
def test_drop_reported_reports_everything_without_a_readable_previous_run(tmp_path, content):
    reported_file = tmp_path / "reported.json"
    if content is not None:
        reported_file.write_text(content)

    assert drop_reported(reported_file, unknown=[(1, "a")], attention=[], notes=[]) == ([(1, "a")], [], [])
    assert json.loads(reported_file.read_text()) == {
        "unknown": [[1, "a"]],
        "attention": [],
        "notes": [],
        "rate_limited_runs": 0,
        "job_status_failure_runs": {},
    }


@pytest.mark.parametrize(
    ("first_dry_run", "second_has_alerts"),
    [
        pytest.param(False, False, id="posted"),
        pytest.param(True, True, id="dry-run-posts-nothing"),
    ],
)
def test_run_reconcile_posts_a_persisting_item_once(client, tmp_path, first_dry_run, second_has_alerts):
    output = tmp_path / "slack-message.json"
    client.rest_get_pages.return_value = [{"total_count": 1500, "workflow_runs": []}]

    def reconcile(dry_run=False):
        client.dry_run = dry_run
        client.graphql.side_effect = [_search_result(), _search_result(), _search_result(), _search_result()]
        return run_reconcile(
            client,
            CONFIG,
            now=NOW,
            run_url="https://run",
            output_file=output,
            workflows_dir=tmp_path,
            reported_file=tmp_path / "reported.json",
        )

    assert reconcile(dry_run=first_dry_run) is True
    output.unlink()
    assert reconcile() is second_has_alerts
    assert output.exists() is second_has_alerts


def _fork_suite(status="IN_PROGRESS", conclusion=None, updated_at="2026-11-10T11:59:30Z"):
    return {
        "createdAt": "2026-11-10T11:59:00Z",
        "updatedAt": updated_at,
        "status": status,
        "conclusion": conclusion,
        "workflowRun": {
            "databaseId": 9,
            "runAttempt": 1,
            "url": RUN_URL,
            "event": "push",
            "workflow": {"resourcePath": "/x/ci-amd.yml"},
        },
    }


RUNNING_FORK_SUITE = _fork_suite()
# Open with `use project ci` and the fork `CI passed` success it had before, which a scheduled run revokes.
PROJECT_CI_NODE = _pr_node(
    9,
    labels={"nodes": [{"name": "use project ci"}]},
    commits={
        "nodes": [
            {
                "commit": {
                    "oid": "sha9",
                    "status": {"context": {"state": "SUCCESS", "description": FORK_CI_PASSED_DESCRIPTION}},
                    "checkSuites": {"nodes": []},
                }
            }
        ]
    },
)


@pytest.fixture
def project_ci_passes(mock_project_ci_heads, mock_report_project_ci_passed, up_to_date_in_run_reconcile):
    """The passes over pull requests whose CI runs in apache/airflow, as a scheduled run makes them."""
    mock_project_ci_heads.side_effect = find_project_ci_label_heads
    mock_report_project_ci_passed.side_effect = report_project_ci_passed
    report_up_to_date, find_cutoff = up_to_date_in_run_reconcile
    report_up_to_date.side_effect = report_ci_up_to_date
    find_cutoff.side_effect = find_rebase_cutoff


def _reconcile_targeted(
    client,
    tmp_path,
    *nodes,
    pull_requests=None,
    fork_reads=((RUNNING_FORK_SUITE,),),
    workflow_state="active",
    reported_file=None,
    jobs=(),
    same_head_others=(),
    search_error=None,
    live_project_ci=False,
):
    """
    A targeted run for ``nodes``, while every search lists them, `PROJECT_CI_NODE` and ``same_head_others``.

    :param pull_requests: the numbers the run is for; those of ``nodes`` by default.
    :param same_head_others: other pull requests, which the search for a head commit lists too.
    :param search_error: raised by every search instead.
    :param fork_reads: the fork's check suites of the head commit at each read; None for an unreadable fork.
    """
    reads = iter(fork_reads)
    by_number = {node["number"]: node for node in (*nodes, *same_head_others)}

    def graphql(query, variables=None, allow_partial=False):
        if "search(" in query:
            if search_error is not None:
                raise search_error
            return _search_result(PROJECT_CI_NODE, *nodes, *same_head_others)
        if "pullRequest(number:" in query:
            numbers = re.findall(r"(pr\d+): pullRequest\(number: (\d+)\)", query)
            return {"repository": {alias: {**by_number[int(n)], "state": "OPEN"} for alias, n in numbers}}
        suites = next(reads)
        return {
            alias: None if suites is None else {"object": {"checkSuites": {"nodes": suites}}}
            for alias in re.findall(r"(pr\d+): repository\(", query)
        }

    def rest_get(path, paginate=False, items_key=None):
        if path.endswith("/actions/workflows/ci-amd.yml"):
            return {"state": workflow_state}
        if path.endswith("/files?per_page=100") or "/status?" in path:
            return []
        if path.startswith(f"repos/{REPO}/pulls/"):
            return {
                "head": {"sha": "sha1"},
                "base": {"ref": "main"},
                "labels": [{"name": "use project ci"}] if live_project_ci else [],
            }
        if path.startswith(f"repos/{REPO}/pulls?"):
            return []
        if "/compare/" in path:
            return {"merge_base_commit": {"sha": MERGE_BASE}, "behind_by": 0, "files": []}
        if path.startswith(f"repos/{REPO}/commits?sha=main"):
            return []
        if "/actions/workflows/fork-ci-monitor.yml/runs" in path:
            return {
                "workflow_runs": [
                    _monitor_run(100, "2026-11-10T11:59:00Z", status="in_progress"),
                    _monitor_run(99, "2026-11-10T11:50:00Z"),
                ]
            }
        raise AssertionError(path)

    client.graphql.side_effect = graphql
    client.rest_get.side_effect = rest_get
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.get_run_jobs.return_value = list(jobs)
    client.dry_run = False
    draft_changes_file = tmp_path / "draft-changes.json"
    run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url=MONITOR_RUN_URL,
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
        reported_file=reported_file,
        draft_changes_file=draft_changes_file,
        pull_requests=pull_requests or [node["number"] for node in nodes],
    )
    return json.loads(draft_changes_file.read_text())


def _mutated_pull_requests(client):
    return {
        call.args[0]
        for method in (
            client.add_labels,
            client.remove_label,
            client.create_comment,
            client.update_comment,
            client.set_status,
            client.close,
            client.delete_run,
        )
        for call in method.call_args_list
    }


def _searches(client):
    return [call for call in client.graphql.call_args_list if "search(" in call.args[0]]


def _slack_text(tmp_path):
    output = tmp_path / "s.json"
    if not output.exists():
        return ""
    return "\n".join(block["text"]["text"] for block in json.loads(output.read_text())["blocks"])


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.time.sleep", autospec=True)
def test_targeted_run_touches_only_its_pull_requests(mock_sleep, client, tmp_path, project_ci_passes):
    _reconcile_targeted(client, tmp_path, _pr_node(1))

    assert _mutated_pull_requests(client) == {1}
    assert (1, "sha1", "success", RUN_URL, CI_RUN_STARTED_DESCRIPTION) in [
        call.args for call in client.set_status.call_args_list
    ]
    assert [call.args[1]["q"] for call in _searches(client)] == [f"repo:{REPO} is:pr is:open sha1"]
    mock_sleep.assert_not_called()


def test_targeted_run_reconciles_a_pull_request_named_twice_once(client, tmp_path):
    _reconcile_targeted(client, tmp_path, _pr_node(1), pull_requests=[1, 1])

    contexts = [call.kwargs.get("context", STATUS_CONTEXT) for call in client.set_status.call_args_list]
    assert contexts == [STATUS_CONTEXT, CI_RUN_STARTED_CONTEXT]


def _head_statuses_after(client, node):
    """The head commit's statuses after the run: its `CI passed`, overwritten by what the run wrote."""
    status = node["commits"]["nodes"][0]["commit"]["status"] or {}
    ci_passed = status.get("ciPassed")
    statuses = {
        CI_PASSED_CONTEXT: (ci_passed["state"].lower(), ci_passed["description"]) if ci_passed else None
    }
    for call in client.set_status.call_args_list:
        statuses[call.kwargs.get("context", STATUS_CONTEXT)] = (call.args[2], call.args[4])
    return statuses


@pytest.mark.parametrize(
    "ci_passed",
    [
        pytest.param(None, id="first-seen"),
        pytest.param(
            {"state": "FAILURE", "description": CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTION},
            id="already-failed-for-the-other-pull-request",
        ),
    ],
)
def test_targeted_run_counts_a_gated_pull_request_of_another_branch_with_the_same_head(
    client, tmp_path, ci_passed
):
    node = _pr_node(
        1,
        isDraft=False,
        commits={
            "nodes": [{"commit": {"oid": "sha1", "status": {"ciPassed": ci_passed} if ci_passed else None}}]
        },
    )
    backport = _pr_node(2, baseRefName="v3-1-test", headRefName="backport", headRefOid="sha1")

    _reconcile_targeted(client, tmp_path, node, same_head_others=[backport])

    statuses = _head_statuses_after(client, node)
    assert statuses[STATUS_CONTEXT] == ("pending", "Maintainers' turn: review and add `use project ci`")
    assert statuses[CI_PASSED_CONTEXT] == ("failure", CI_PASSED_NEEDS_PROJECT_CI_DESCRIPTION)
    client.add_labels.assert_called_once_with(1, ["needs project ci"])
    assert _mutated_pull_requests(client) == {1}


def test_targeted_run_leaves_its_pull_requests_when_the_head_commit_search_fails(client, tmp_path):
    draft_changes = _reconcile_targeted(
        client, tmp_path, _pr_node(1), search_error=GitHubError("gh api failed: HTTP 502")
    )

    assert draft_changes == []
    assert _mutated_pull_requests(client) == set()


@pytest.mark.parametrize(
    ("ci_passed", "same_head_others", "status"),
    [
        pytest.param(
            {"state": "SUCCESS", "description": CI_PASSED_PROJECT_DESCRIPTION},
            [],
            "No action needed: CI is running in the fork",
            id="project-ci-passed-over-a-running-fork",
        ),
        pytest.param(
            {"state": "FAILURE", "description": stale_ci_passed_description(STALE_BEHIND_REASON)},
            [_pr_node(2, baseRefName="v3-1-test", headRefOid="sha1")],
            "Maintainers' turn: review and add `use project ci`",
            id="project-ci-result-to-rebase-under-needs-project-ci",
        ),
        pytest.param(
            {"state": "PENDING", "description": CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION},
            [_pr_node(2, baseRefName="v3-1-test", headRefOid="sha1")],
            "Maintainers' turn: review and add `use project ci`",
            id="waiting-for-project-ci-under-needs-project-ci",
        ),
    ],
)
def test_targeted_run_leaves_a_ci_passed_that_project_ci_keeps(
    client, tmp_path, ci_passed, same_head_others, status
):
    node = _pr_node(
        1, isDraft=False, commits={"nodes": [{"commit": {"oid": "sha1", "status": {"ciPassed": ci_passed}}}]}
    )

    _reconcile_targeted(client, tmp_path, node, same_head_others=same_head_others)

    statuses = _head_statuses_after(client, node)
    assert statuses[STATUS_CONTEXT][1] == status
    assert statuses[CI_PASSED_CONTEXT] == (ci_passed["state"].lower(), ci_passed["description"])


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.time.sleep", autospec=True)
def test_targeted_run_reads_the_fork_again_until_it_lists_the_run(mock_sleep, client, tmp_path):
    _reconcile_targeted(client, tmp_path, _pr_node(1), fork_reads=([], [RUNNING_FORK_SUITE]))

    assert client.set_status.call_args_list[0].args[:3] == (1, "sha1", "pending")
    assert "running" in client.create_comment.call_args.args[1]
    assert mock_sleep.call_count == 1


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.time.sleep", autospec=True)
def test_targeted_run_leaves_a_pull_request_whose_fork_lists_no_run(mock_sleep, client, tmp_path):
    draft_changes = _reconcile_targeted(client, tmp_path, _pr_node(1), fork_reads=([], [], []))

    assert draft_changes == []
    assert _mutated_pull_requests(client) == set()
    assert _slack_text(tmp_path) == ""
    assert mock_sleep.call_count == 2


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.time.sleep", autospec=True)
def test_targeted_run_reports_a_fork_that_becomes_unreadable_while_it_waits(mock_sleep, client, tmp_path):
    _reconcile_targeted(client, tmp_path, _pr_node(1), fork_reads=([], None, []))

    assert "fork someone/my-airflow is not readable" in _slack_text(tmp_path)
    assert _mutated_pull_requests(client) == set()
    assert mock_sleep.call_count == 1


def _status_context(status, created_at="2026-11-10T11:00:00Z"):
    state, target_url, description = status
    return {
        "state": state.upper(),
        "targetUrl": target_url,
        "description": description,
        "createdAt": created_at,
    }


@pytest.mark.parametrize(
    "node",
    [
        pytest.param(_pr_node(1, isDraft=False), id="undecided"),
        pytest.param(
            _pr_node(
                1,
                isDraft=False,
                labels={"nodes": [{"name": "fork ci required"}, {"name": "needs project ci"}]},
                commits={
                    "nodes": [
                        {
                            "commit": {
                                "oid": "sha1",
                                "status": {"context": _status_context(NEEDS_PROJECT_CI_STATUS)},
                            }
                        }
                    ]
                },
                timelineItems={
                    "nodes": [
                        {
                            "__typename": "BaseRefChangedEvent",
                            "createdAt": "2026-11-10T11:30:00Z",
                            "previousRefName": "v3-1-test",
                            "currentRefName": "main",
                        }
                    ]
                },
            ),
            id="needs-project-ci-before-a-retarget",
        ),
    ],
)
def test_targeted_run_leaves_a_green_pull_request_to_the_scheduled_runs(client, tmp_path, node):
    green = _fork_suite("COMPLETED", "SUCCESS")

    draft_changes = _reconcile_targeted(client, tmp_path, node, fork_reads=([green],))

    assert draft_changes == []
    assert _mutated_pull_requests(client) == set()


@mock.patch(
    "airflow_breeze.utils.fork_ci_reconcile.is_project_ci_rerun_authorized",
    autospec=True,
    return_value=True,
)
def test_targeted_run_does_nothing_for_a_trusted_author(mock_authorized, client, tmp_path):
    node = _pr_node(1, authorAssociation="MEMBER", labels={"nodes": []})

    assert _reconcile_targeted(client, tmp_path, node) == []
    assert _mutated_pull_requests(client) == set()
    mock_authorized.assert_not_called()
    client.approve_run.assert_not_called()
    client.rerun_run.assert_not_called()


@mock.patch(
    "airflow_breeze.utils.fork_ci_reconcile.is_project_ci_rerun_authorized",
    autospec=True,
    return_value=True,
)
def test_targeted_run_preserves_early_project_ci_label_without_live_authorization(
    mock_authorized, client, tmp_path
):
    node = _pr_node(1, labels={"nodes": [{"name": "use project ci"}]})

    _reconcile_targeted(client, tmp_path, node)

    client.add_labels.assert_any_call(1, ["fork ci required"])
    client.approve_run.assert_not_called()
    client.rerun_run.assert_not_called()
    assert mock.call(1, "use project ci") not in client.remove_label.call_args_list
    assert _mutated_pull_requests(client) == {1}


def test_targeted_run_releases_early_authorized_project_ci(client, tmp_path):
    node = _pr_node(1, labels={"nodes": [{"name": "use project ci"}]})
    held = mock.Mock(
        spec=["id", "conclusion", "created_at"],
        id=77,
        conclusion="action_required",
        created_at=NOW - timedelta(seconds=10),
    )

    with (
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.is_project_ci_rerun_authorized",
            autospec=True,
            return_value=True,
        ),
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.project_ci_authorized_at",
            autospec=True,
            return_value=NOW,
        ),
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.BypassFinder.find_latest_gated_run",
            autospec=True,
            return_value=held,
        ),
    ):
        _reconcile_targeted(client, tmp_path, node, live_project_ci=True)

    client.add_labels.assert_any_call(1, ["fork ci required"])
    client.approve_run.assert_called_once_with(1, 77)
    client.rerun_run.assert_not_called()


def test_targeted_run_labels_a_new_pull_request_and_explains_the_setup(client, tmp_path):
    node = _pr_node(1, isDraft=False, labels={"nodes": []})

    draft_changes = _reconcile_targeted(
        client, tmp_path, node, fork_reads=([],), workflow_state="disabled_manually"
    )

    client.add_labels.assert_any_call(1, ["fork ci required"])
    assert "gh workflow enable ci-amd.yml" in client.create_comment.call_args.args[1]
    assert client.set_status.call_args.args[:3] == (1, "sha1", "error")
    assert draft_changes == [{"number": 1, "node_id": "PR_1", "draft": True, "release": False}]
    assert _mutated_pull_requests(client) == {1}


SCHEDULED_RUN_RECORD = {
    "unknown": [[9, "x"]],
    "attention": [],
    "notes": [],
    "rate_limited_runs": 2,
    "job_status_failure_runs": {"9": 3},
}


def test_targeted_run_leaves_job_statuses_and_the_run_counts_to_the_scheduled_runs(client, tmp_path):
    reported_file = tmp_path / "reported.json"
    reported_file.write_text(json.dumps(SCHEDULED_RUN_RECORD))
    failed_long_ago = _fork_suite("COMPLETED", "FAILURE", updated_at="2026-11-10T10:00:00Z")

    _reconcile_targeted(
        client,
        tmp_path,
        _pr_node(1),
        fork_reads=([failed_long_ago],),
        reported_file=reported_file,
        jobs=[_fork_job("Tests", conclusion="failure")],
    )

    contexts = [call.kwargs.get("context", STATUS_CONTEXT) for call in client.set_status.call_args_list]
    assert contexts == [STATUS_CONTEXT, CI_RUN_STARTED_CONTEXT]
    paths = [call.args[0] for call in client.rest_get.call_args_list]
    assert not [path for path in paths if "/status?" in path or "fork-ci-monitor.yml/runs" in path]
    assert _slack_text(tmp_path) == ""
    assert json.loads(reported_file.read_text()) == SCHEDULED_RUN_RECORD


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.time.sleep", autospec=True)
def test_targeted_run_adds_the_items_it_posts_to_the_record(mock_sleep, client, tmp_path):
    reported_file = tmp_path / "reported.json"
    reported_file.write_text(json.dumps(SCHEDULED_RUN_RECORD))

    def reconcile():
        (tmp_path / "s.json").unlink(missing_ok=True)
        _reconcile_targeted(client, tmp_path, _pr_node(1), fork_reads=([], None), reported_file=reported_file)
        return _slack_text(tmp_path)

    assert "fork someone/my-airflow is not readable" in reconcile()
    assert reconcile() == ""
    record = json.loads(reported_file.read_text())
    assert [number for number, _ in record.pop("unknown")] == [9, 1]
    assert record == {key: value for key, value in SCHEDULED_RUN_RECORD.items() if key != "unknown"}


def test_targeted_run_leaves_pull_requests_it_cannot_read_to_the_scheduled_runs(client, tmp_path):
    client.graphql.side_effect = GitHubError("gh api failed: HTTP 502")
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    has_alerts = run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url=MONITOR_RUN_URL,
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
        pull_requests=[1],
    )

    assert has_alerts is False
    assert _mutated_pull_requests(client) == set()


@pytest.mark.parametrize(
    ("args", "env", "expected"),
    [
        pytest.param([], {}, (), id="all"),
        pytest.param(["--pull-request", "12", "--pull-request", "34"], {}, (12, 34), id="options"),
        pytest.param([], {"PULL_REQUESTS": "12 34"}, (12, 34), id="workflow-input"),
        pytest.param([], {"PULL_REQUESTS": ""}, (), id="empty-workflow-input"),
    ],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.run_reconcile", autospec=True, return_value=False)
def test_command_passes_the_pull_requests(mock_run, tmp_path, monkeypatch, args, env, expected):
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    result = CliRunner().invoke(fork_ci_reconcile, ["--output-file", str(tmp_path / "s.json"), *args])

    assert result.exit_code == 0, result.output
    assert mock_run.call_args.kwargs["pull_requests"] == expected


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.run_reconcile", autospec=True, return_value=False)
def test_command_rejects_a_pull_request_that_is_not_a_number(mock_run, tmp_path, monkeypatch):
    monkeypatch.setenv("PULL_REQUESTS", "12 $(id)")

    result = CliRunner().invoke(fork_ci_reconcile, ["--output-file", str(tmp_path / "s.json")])

    assert result.exit_code == 2
    mock_run.assert_not_called()


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.run_reconcile", autospec=True, return_value=False)
def test_command_prints_no_local_reproduction_in_ci(mock_run, tmp_path, monkeypatch):
    monkeypatch.setenv("CI", "true")
    monkeypatch.setenv("GITHUB_ACTIONS", "true")

    result = CliRunner().invoke(fork_ci_reconcile, ["--output-file", str(tmp_path / "s.json")])

    assert result.exit_code == 0, result.output
    assert "HOW TO REPRODUCE LOCALLY" not in result.output


def test_slack_payload_stays_within_slack_limits():
    attention = [(n, "x" * 2000) for n in range(500)]

    payload = build_slack_payload(
        unknown=[], attention=attention, repo=REPO, run_url="https://run", channel="c"
    )

    texts = [block["text"]["text"] for block in payload["blocks"]]
    assert len(texts) == 50
    assert all(len(text) <= 3000 for text in texts)
    assert "…" in texts[1]
    assert texts[-1].startswith("_")
    assert "more sections are in the <https://run|run log>" in texts[-1]


@pytest.mark.parametrize(
    ("fork", "ci_run_started_state", "expected"),
    [
        pytest.param(GREEN, None, ("success", RUN_URL, CI_RUN_STARTED_DESCRIPTION), id="green"),
        pytest.param(
            ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL),
            "pending",
            ("success", RUN_URL, CI_RUN_STARTED_DESCRIPTION),
            id="running",
        ),
        pytest.param(GREEN, "success", None, id="already-reported"),
        pytest.param(ForkObservation(workflow_state="active"), None, None, id="no-fork-run"),
    ],
)
def test_ci_run_started_is_reported_once_the_fork_runs_the_head_commit(fork, ci_run_started_state, expected):
    plan, _, _ = _classify(_pr(ci_run_started_state=ci_run_started_state), fork)

    assert plan.ci_run_started == expected


def test_apply_plan_posts_ci_run_started_under_its_own_context(client):
    plan, _, _ = _classify(_pr(), GREEN)

    apply_plan(client, _pr(), plan)

    assert (
        mock.call(
            42, "abc123", "success", RUN_URL, CI_RUN_STARTED_DESCRIPTION, context=CI_RUN_STARTED_CONTEXT
        )
        in client.set_status.call_args_list
    )


@pytest.mark.parametrize(
    ("ci_run_at", "checked"),
    [
        pytest.param(CREATED + timedelta(days=1), True, id="run-since-joining"),
        pytest.param(None, False, id="no-run-since-joining"),
    ],
)
def test_older_pilot_pull_request_is_checked_for_tampering_after_a_run_since_joining(ci_run_at, checked):
    config = dataclasses.replace(CONFIG, enabled=False, pilot={"someone": CREATED + timedelta(hours=1)})

    _, find_bypass, _ = _classify(_pr(ci_run_at=ci_run_at), GREEN, config=config)

    assert find_bypass.called is checked


def test_apply_plan_posts_ci_passed_under_its_own_context(client):
    plan, _, _ = _classify(_pr(), GREEN)

    apply_plan(client, _pr(), plan)

    assert mock.call(42, "abc123", *CI_PASSED, context="CI passed") in client.set_status.call_args_list


def _compare(behind, files, merge_base=MERGE_BASE):
    return {"merge_base_commit": {"sha": merge_base}, "behind_by": behind, "files": files}


def _files(*paths):
    return [{"filename": path} for path in paths]


HEAD_COMPARE = f"repos/{REPO}/compare/providers-fab%2Fv1-5...someone:abc123?per_page=1"
BASE_COMPARE = f"repos/{REPO}/compare/{MERGE_BASE}...providers-fab%2Fv1-5?per_page=1"
PR_FILES = f"repos/{REPO}/pulls/42/files?per_page=100"


@pytest.mark.parametrize(
    ("responses", "expected", "expected_calls"),
    [
        pytest.param(
            [_compare(0, _files("a.py"))], BaseCheck(MERGE_BASE, 0, ()), [HEAD_COMPARE], id="up-to-date"
        ),
        pytest.param(
            [_compare(5, _files("a.py", "b.py")), _compare(0, _files("c.py"))],
            BaseCheck(MERGE_BASE, 5, ()),
            [HEAD_COMPARE, BASE_COMPARE],
            id="no-overlap",
        ),
        pytest.param(
            [
                _compare(5, [*_files("b.py"), {"filename": "new.py", "previous_filename": "a.py"}]),
                _compare(0, _files("b.py", "a.py", "c.py")),
            ],
            BaseCheck(MERGE_BASE, 5, ("a.py", "b.py")),
            [HEAD_COMPARE, BASE_COMPARE],
            id="overlap-with-rename",
        ),
        pytest.param(
            [_compare(5, _files("a.py")), _compare(0, _files(*(f"f{i}" for i in range(300))))],
            BaseCheck(MERGE_BASE, 5, None),
            [HEAD_COMPARE, BASE_COMPARE],
            id="base-side-at-cap",
        ),
        pytest.param(
            [
                _compare(5, _files(*(f"f{i}" for i in range(300)))),
                _compare(0, _files("g.py", "f301")),
                _files(*(f"f{i}" for i in range(400))),
            ],
            BaseCheck(MERGE_BASE, 5, ("f301",)),
            [HEAD_COMPARE, BASE_COMPARE, PR_FILES],
            id="large-pull-request-listed-in-full",
        ),
        pytest.param(GitHubError("gh api failed: HTTP 500"), None, [HEAD_COMPARE], id="unreadable"),
    ],
)
def test_compare_with_base(client, responses, expected, expected_calls):
    client.rest_get.side_effect = responses

    assert compare_with_base(client, REPO, _pr(base_ref="providers-fab/v1-5")) == expected
    assert [call.args[0] for call in client.rest_get.call_args_list] == expected_calls


TESTED_BASE = "b" * 40
TESTED_MERGE_BASE = "e" * 40
TESTED = ForkRunMerge("providers-fab/v1-5", TESTED_BASE, TESTED_MERGE_BASE)
TESTED_HEAD_COMPARE = f"repos/{REPO}/compare/{TESTED_BASE}...someone:abc123?per_page=1"
TESTED_BASE_COMPARE = f"repos/{REPO}/compare/{TESTED_BASE}...providers-fab%2Fv1-5?per_page=1"


def _tested_base(status="ahead", ahead_by=7):
    return {"status": status, "ahead_by": ahead_by}


@pytest.mark.parametrize(
    ("tested", "responses", "expected"),
    [
        pytest.param(
            TESTED,
            [_compare(0, [], merge_base=TESTED_MERGE_BASE), _tested_base()],
            BaseCheck(TESTED_BASE, 7, (), merged=True),
            id="merged",
        ),
        pytest.param(
            TESTED,
            [_compare(0, [], merge_base=TESTED_MERGE_BASE), _tested_base("identical", 0)],
            BaseCheck(TESTED_BASE, 0, (), merged=True),
            id="merged-with-the-tip",
        ),
        pytest.param(
            TESTED._replace(base_ref="main"),
            [],
            None,
            id="merged-with-another-branch",
        ),
        pytest.param(
            TESTED,
            [_compare(0, [], merge_base="c" * 40), _tested_base()],
            None,
            id="other-merge-base",
        ),
        pytest.param(
            TESTED,
            [_compare(0, [], merge_base=TESTED_MERGE_BASE), _tested_base("diverged")],
            None,
            id="not-on-the-base-branch",
        ),
        pytest.param(
            TESTED,
            [GitHubError("gh api failed: HTTP 500")],
            None,
            id="merge-not-checkable",
        ),
    ],
)
def test_compare_with_base_checks_the_merge_the_fork_run_tested(client, tested, responses, expected):
    client.rest_get.side_effect = responses

    check = compare_with_base(
        client, REPO, _pr(base_ref="providers-fab/v1-5"), find_tested_merge=lambda: tested
    )

    assert check == expected
    if expected is not None:
        assert [call.args[0] for call in client.rest_get.call_args_list] == [
            TESTED_HEAD_COMPARE,
            TESTED_BASE_COMPARE,
        ]


def _build_info(*steps):
    return {
        "name": "Build info",
        "steps": [{"name": name, "conclusion": conclusion} for name, conclusion in steps],
    }


MERGE_STEP = (
    f"Test merged with apache/airflow providers-fab/v1-5@{TESTED_BASE}, merge base {TESTED_MERGE_BASE}"
)


@pytest.mark.parametrize(
    ("jobs", "expected"),
    [
        pytest.param([_build_info(("Checkout", "success"), (MERGE_STEP, "success"))], TESTED, id="named"),
        pytest.param([_build_info((MERGE_STEP, "skipped"))], None, id="step-skipped"),
        pytest.param(
            [_build_info(("Test merged with apache/airflow main@, merge base ", "skipped"))],
            None,
            id="no-merge",
        ),
        pytest.param(
            [{"name": "Static checks", "steps": [{"name": MERGE_STEP, "conclusion": "success"}]}],
            None,
            id="other-job",
        ),
        pytest.param([{"name": "Build info"}], None, id="steps-not-listed"),
    ],
)
def test_find_tested_merge(jobs, expected):
    assert find_tested_merge(jobs) == expected


def test_read_tested_merge_reuses_the_jobs_read_in_this_run(client):
    read_jobs = {1: [_build_info((MERGE_STEP, "success"))]}

    assert read_tested_merge(client, _pr(), COMPLETED_RUN, read_jobs) == TESTED
    client.get_run_jobs.assert_not_called()


def test_read_tested_merge_reads_the_jobs_once(client):
    client.get_run_jobs.return_value = [_build_info((MERGE_STEP, "success"))]
    read_jobs: dict = {}

    assert read_tested_merge(client, _pr(), COMPLETED_RUN, read_jobs) == TESTED
    assert read_jobs == {1: client.get_run_jobs.return_value}


def test_read_tested_merge_without_readable_jobs(client):
    client.get_run_jobs.side_effect = GitHubError("gh api failed: HTTP 502")

    with pytest.raises(GitHubError):
        read_tested_merge(client, _pr(), COMPLETED_RUN, {})


def test_compare_with_base_waits_for_a_readable_merge_report(client):
    def unreadable():
        raise GitHubError("could not read the jobs")

    assert compare_with_base(client, REPO, _pr(), find_tested_merge=unreadable) is None
    client.rest_get.assert_not_called()


def _fork_job(name, status="completed", conclusion="success", url=None):
    return {
        "name": name,
        "status": status,
        "conclusion": conclusion,
        "html_url": url or f"https://job/{name}",
    }


def test_build_job_statuses_reports_each_finished_job():
    jobs = [
        _fork_job("Static checks"),
        _fork_job("Postgres tests: core / A", conclusion="failure"),
        _fork_job("Helm tests", status="in_progress", conclusion=None),
        _fork_job("Kubernetes tests", status="queued", conclusion=None),
        _fork_job("Special tests", conclusion="cancelled"),
        _fork_job("Java SDK tests", conclusion="skipped"),
        _fork_job("Fork CI gate"),
        _fork_job("CI passed"),
        _fork_job("Check if the run is needed"),
    ]

    statuses = build_job_statuses(jobs)

    assert {
        context.removeprefix(JOB_STATUS_CONTEXT_PREFIX): state for context, (state, _, _) in statuses.items()
    } == {
        "Static checks": "success",
        "Postgres tests: core / A": "failure",
    }
    assert statuses[f"{JOB_STATUS_CONTEXT_PREFIX}Static checks"][1] == "https://job/Static checks"


def test_build_job_statuses_reports_the_worst_of_jobs_sharing_a_name():
    jobs = [
        _fork_job("Tests", url="ok"),
        _fork_job("Tests", conclusion="failure", url="bad"),
        _fork_job("Tests", url="ok2"),
    ]

    assert build_job_statuses(jobs)[f"{JOB_STATUS_CONTEXT_PREFIX}Tests"][:2] == ("failure", "bad")


@pytest.mark.parametrize("name", ["Tests (AMD)", "CI passed (fork)", "x\nCI passed", "Cancelled jobs"])
def test_build_job_statuses_cannot_post_the_reconciler_contexts(name):
    (context,) = build_job_statuses([_fork_job(name)])

    assert context.startswith(JOB_STATUS_CONTEXT_PREFIX)
    assert context not in (STATUS_CONTEXT, CANCELLED_JOBS_CONTEXT, CI_PASSED_CONTEXT)
    assert "\n" not in context


RUNNING_RUN = ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL, run_id=1)
COMPLETED_RUN = ForkObservation(
    suite_status="COMPLETED", suite_conclusion="FAILURE", run_url=RUN_URL, run_id=1, run_attempt=1
)


def _reporter_client(client, jobs, current=()):
    def rest_get(path, paginate=False, items_key=None):
        if path.startswith(f"repos/{REPO}/commits/abc123/status"):
            return list(current)
        raise AssertionError(path)

    client.rest_get.side_effect = rest_get
    client.get_run_jobs.side_effect = lambda repo, run_id: (
        jobs if (repo, run_id) == ("someone/airflow", 1) else pytest.fail(f"{repo} run {run_id}")
    )
    return client


def test_job_status_reporter_posts_changed_statuses_failures_first(client):
    failed_before = {
        "context": f"{JOB_STATUS_CONTEXT_PREFIX}Helm tests",
        "state": "failure",
        "target_url": "https://job/Helm tests",
        "description": "Failed in the fork - see Details",
    }
    _reporter_client(
        client,
        [_fork_job("Static checks"), _fork_job("Helm tests"), _fork_job("Unit", conclusion="failure")],
        [failed_before],
    )

    key = JobStatusReporter(client, repo=REPO).report(_pr(), COMPLETED_RUN)

    assert key == "1:1:FAILURE:2:0"
    assert [(c.args[2], c.kwargs["context"]) for c in client.set_status.call_args_list] == [
        ("failure", f"{JOB_STATUS_CONTEXT_PREFIX}Unit"),
        ("success", f"{JOB_STATUS_CONTEXT_PREFIX}Helm tests"),
    ]


def test_job_status_reporter_leaves_what_does_not_fit_in_the_budget_for_the_next_run(client):
    _reporter_client(client, [_fork_job(name, conclusion="failure") for name in "ABC"])
    reporter = JobStatusReporter(client, repo=REPO, budget=2)

    assert reporter.report(_pr(), COMPLETED_RUN) is None
    assert [c.kwargs["context"] for c in client.set_status.call_args_list] == [
        f"{JOB_STATUS_CONTEXT_PREFIX}A",
        f"{JOB_STATUS_CONTEXT_PREFIX}B",
    ]
    assert reporter.remaining == 0
    assert reporter.deferred == [42]


def test_job_status_reporter_does_not_record_a_run_in_progress(client):
    _reporter_client(
        client, [_fork_job("A", conclusion="failure"), _fork_job("B", status="in_progress", conclusion=None)]
    )

    assert JobStatusReporter(client, repo=REPO).report(_pr(), RUNNING_RUN) is None
    client.set_status.assert_called_once()
    assert client.set_status.call_args.kwargs["context"] == f"{JOB_STATUS_CONTEXT_PREFIX}A"


@pytest.mark.parametrize(
    ("marker_jobs", "marker_sha", "reads", "expected"),
    [
        pytest.param("1:1:FAILURE:7:1", "abc123", False, "1:1:FAILURE:7:1", id="already-reported"),
        pytest.param("1:1:FAILURE", "abc123", True, "1:1:FAILURE:0:0", id="recorded-before-the-counts"),
        pytest.param(
            "1:1:FAILURE:7", "abc123", True, "1:1:FAILURE:0:0", id="recorded-with-the-passed-count-only"
        ),
        pytest.param(
            "1:1:SUCCESS:7:1", "abc123", True, "1:1:FAILURE:0:0", id="re-run-with-another-conclusion"
        ),
        pytest.param(
            "1:2:FAILURE:7:1",
            "abc123",
            True,
            "1:1:FAILURE:0:0",
            id="another-attempt-with-the-same-conclusion",
        ),
        pytest.param("1:1:FAILURE:7:1", "other", True, "1:1:FAILURE:0:0", id="marker-of-another-commit"),
    ],
)
def test_job_status_reporter_reads_a_completed_run_once(client, marker_jobs, marker_sha, reads, expected):
    _reporter_client(client, [])
    pr = _pr(marker=dataclasses.replace(_marker("failed", sha=marker_sha), jobs=marker_jobs))

    assert JobStatusReporter(client, repo=REPO).report(pr, COMPLETED_RUN) == expected
    assert client.rest_get.called is reads


@pytest.mark.parametrize(
    "fork",
    [ForkObservation(), ForkObservation(error="fork not readable"), ForkObservation(workflow_state="active")],
)
def test_job_status_reporter_without_a_fork_run(client, fork):
    assert JobStatusReporter(client, repo=REPO).report(_pr(), fork) is None
    client.rest_get.assert_not_called()


def test_classify_records_the_reported_run_in_the_marker():
    plan = classify(
        _pr(marker=_marker("running")),
        dataclasses.replace(COMPLETED_RUN),
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=mock.Mock(return_value=None),
        changes_ci_files=mock.Mock(return_value=False),
        jobs_reported="1:1:FAILURE",
    )

    assert parse_marker(plan.marker_comment).jobs == "1:1:FAILURE"


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_reports_job_statuses_before_classifying(
    mock_classify, mock_reporter, client, tmp_path
):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_reporter.return_value.report.return_value = "7:SUCCESS"
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1, headRepository={"nameWithOwner": "someone/airflow"})),
        _search_result(),
        {"pr0": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.return_value = {"state": "active"}

    run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )

    (pr, fork), _ = mock_reporter.return_value.report.call_args
    assert pr.number == 1
    assert mock_classify.call_args.kwargs["jobs_reported"] == "7:SUCCESS"
    find_failed = mock_classify.call_args.kwargs["find_failed_jobs"]
    assert find_failed.func is read_failed_jobs
    assert find_failed.args == (client, pr, fork, mock_reporter.call_args.kwargs["read_jobs"])


@pytest.mark.parametrize("status", ["queued", "in_progress", "waiting"])
def test_build_job_statuses_leaves_unfinished_jobs_to_the_aggregate_status(status):
    assert build_job_statuses([_fork_job("A", status=status, conclusion=None, url="u")]) == {}


def _stale(state):
    return {
        "context": f"{JOB_STATUS_CONTEXT_PREFIX}Gone",
        "state": state,
        "target_url": "https://job/Gone",
        "description": "Running in the fork - see Details",
    }


@pytest.mark.parametrize(
    ("fork", "resolved"),
    [pytest.param(COMPLETED_RUN, True, id="completed"), pytest.param(RUNNING_RUN, False, id="running")],
)
def test_job_status_reporter_resolves_jobs_missing_from_a_completed_run(client, fork, resolved):
    _reporter_client(client, [], [_stale("pending")])

    JobStatusReporter(client, repo=REPO).report(_pr(), fork)

    expected = [
        mock.call(
            42,
            "abc123",
            STALE_JOB_STATUS[0],
            "https://job/Gone",
            STALE_JOB_STATUS[1],
            context=f"{JOB_STATUS_CONTEXT_PREFIX}Gone",
        )
    ]
    assert client.set_status.call_args_list == (expected if resolved else [])


def test_job_status_reporter_leaves_other_contexts_alone(client):
    other = {"context": STATUS_CONTEXT, "state": "pending", "target_url": "u", "description": "d"}
    _reporter_client(client, [], [other])

    JobStatusReporter(client, repo=REPO).report(_pr(), COMPLETED_RUN)

    client.set_status.assert_not_called()


def test_job_status_reporter_charges_each_write_even_when_a_later_one_fails(client):
    _reporter_client(client, [_fork_job(name, conclusion="failure") for name in "ABC"])
    client.set_status.side_effect = [None, GitHubError("HTTP 500")]
    reporter = JobStatusReporter(client, repo=REPO, budget=10)

    with pytest.raises(GitHubError):
        reporter.report(_pr(), COMPLETED_RUN)

    assert reporter.remaining == 9


def _reconcile_with_reporter(client, tmp_path, config=CONFIG, reported_file=None):
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1, headRepository={"nameWithOwner": "someone/airflow"})),
        _search_result(),
        {"pr0": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.return_value = {"state": "active"}
    return run_reconcile(
        client,
        config,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
        reported_file=reported_file,
    )


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.find_job_counts", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_shows_the_job_counts(mock_classify, mock_reporter, mock_counts, client, tmp_path):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    mock_counts.return_value = JobCounts(17, 2)

    _reconcile_with_reporter(client, tmp_path)

    assert mock_classify.call_args.kwargs["job_counts"] == JobCounts(17, 2)


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_classifies_when_reporting_job_statuses_fails(
    mock_classify, mock_reporter, client, tmp_path
):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_reporter.return_value.report.side_effect = GitHubError("HTTP 502")
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []

    _reconcile_with_reporter(client, tmp_path)

    assert mock_classify.call_args.kwargs["jobs_reported"] is None


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_reports_failing_job_statuses_once_when_failing_persists(
    mock_classify, mock_reporter, client, tmp_path
):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    client.dry_run = False
    reported_file = tmp_path / "reported.json"
    reported_file.write_text("{}")
    alerts = []
    failures = [GitHubError("HTTP 502"), GitHubError("stream ID 1; CANCEL")]
    errors = [
        GitHubError("HTTP 502"),
        GitHubError("HTTP 502"),
        None,
        *(failures[run % 2] for run in range(JOB_STATUS_FAILURE_RUNS_BEFORE_ALERT + 1)),
    ]
    for error in errors:
        mock_reporter.return_value.report.side_effect = error
        mock_reporter.return_value.report.return_value = None
        alerts.append(_reconcile_with_reporter(client, tmp_path, reported_file=reported_file))

    assert alerts == [*[False] * (JOB_STATUS_FAILURE_RUNS_BEFORE_ALERT + 2), True, False]
    assert JOB_STATUSES_FAILED_REASON in (tmp_path / "s.json").read_text()
    assert json.loads(reported_file.read_text())["job_status_failure_runs"] == {
        "1": JOB_STATUS_FAILURE_RUNS_BEFORE_ALERT + 1
    }


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        pytest.param(None, {}, id="missing"),
        pytest.param("not json", {}, id="not-json"),
        pytest.param("[]", {}, id="not-a-dict"),
        pytest.param('{"deferred_runs": 1}', {}, id="recorded-before-the-count"),
        pytest.param('{"job_status_failure_runs": []}', {}, id="malformed-counts"),
        pytest.param(
            '{"job_status_failure_runs": {"1": 2, "x": 3, "4": true, "5": "6"}}',
            {1: 2},
            id="malformed-entries",
        ),
    ],
)
def test_read_job_status_failure_runs(tmp_path, content, expected):
    reported_file = tmp_path / "reported.json"
    if content is not None:
        reported_file.write_text(content)

    assert read_job_status_failure_runs(reported_file) == expected


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_without_job_statuses(mock_classify, mock_reporter, client, tmp_path):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []

    _reconcile_with_reporter(client, tmp_path, config=dataclasses.replace(CONFIG, job_statuses=False))

    mock_reporter.return_value.report.assert_not_called()
    assert mock_classify.call_args.kwargs["jobs_reported"] is None


def test_job_status_reporter_does_not_read_without_writes_left(client):
    reporter = JobStatusReporter(client, repo=REPO, budget=0)

    assert reporter.report(_pr(), COMPLETED_RUN) is None
    client.rest_get.assert_not_called()
    assert reporter.deferred == [42]


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_does_not_alert_on_deferred_job_statuses(
    mock_classify, mock_reporter, client, tmp_path
):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = [1]
    mock_reporter.return_value.delayed = []

    assert _reconcile_with_reporter(client, tmp_path) is False


@pytest.mark.parametrize(
    ("since_previous_run", "budget"),
    [
        pytest.param(None, 20, id="no-previous-run"),
        pytest.param(timedelta(minutes=5), 20, id="on-the-cron"),
        pytest.param(timedelta(minutes=9, seconds=30), 38, id="started-late"),
        pytest.param(timedelta(minutes=1), 4, id="queued-behind-the-previous-run"),
        pytest.param(timedelta(hours=3), 40, id="after-a-gap"),
        pytest.param(timedelta(minutes=-1), 0, id="clock-skew"),
    ],
)
def test_compute_job_status_budget(since_previous_run, budget):
    assert compute_job_status_budget(since_previous_run) == budget


def test_job_status_budget_after_a_gap_is_capped():
    assert compute_job_status_budget(MAX_JOB_STATUS_BUDGET_INTERVAL) == compute_job_status_budget(
        MAX_JOB_STATUS_BUDGET_INTERVAL * 2
    )


MONITOR_RUN_URL = "https://github.com/apache/airflow/actions/runs/100"


def _monitor_run(run_id, started, status="completed", attempt=1):
    return {"id": run_id, "status": status, "run_started_at": started, "run_attempt": attempt}


@pytest.mark.parametrize(
    ("runs", "expected"),
    [
        pytest.param(
            [
                _monitor_run(102, "2026-11-10T11:59:00Z", status="pending"),
                _monitor_run(100, "2026-11-10T11:58:00Z", status="in_progress"),
                _monitor_run(99, "2026-11-10T11:51:00Z"),
                _monitor_run(98, "2026-11-10T11:42:00Z"),
            ],
            timedelta(minutes=7),
            id="previous-started-run",
        ),
        pytest.param([_monitor_run(100, "2026-11-10T11:58:00Z")], None, id="first-run"),
        pytest.param([_monitor_run(99, "2026-11-10T11:51:00Z")], None, id="this-run-not-listed"),
    ],
)
def test_find_time_since_previous_monitor_run(client, runs, expected):
    client.rest_get.return_value = {"workflow_runs": runs}

    assert find_time_since_previous_monitor_run(client, REPO, run_url=MONITOR_RUN_URL) == expected
    client.rest_get.assert_called_once_with(
        f"repos/{REPO}/actions/workflows/fork-ci-monitor.yml/runs?event=schedule&per_page=10"
    )


@pytest.mark.parametrize(
    ("previous_attempt_start", "expected"),
    [
        pytest.param("2026-11-10T12:03:00Z", timedelta(minutes=3), id="counts-from-the-previous-attempt"),
        pytest.param("2026-11-10T11:50:00Z", timedelta(minutes=6), id="later-run-in-between"),
    ],
)
def test_find_time_since_previous_monitor_run_for_a_re_run(client, previous_attempt_start, expected):
    def rest_get(path):
        if path.endswith("/actions/runs/100/attempts/2"):
            return {"id": 100, "run_attempt": 2, "run_started_at": previous_attempt_start}
        return {
            "workflow_runs": [
                _monitor_run(100, "2026-11-10T12:06:00Z", status="in_progress", attempt=3),
                _monitor_run(99, "2026-11-10T12:00:00Z"),
            ]
        }

    client.rest_get.side_effect = rest_get

    assert find_time_since_previous_monitor_run(client, REPO, run_url=MONITOR_RUN_URL) == expected


def test_find_time_since_previous_monitor_run_when_the_previous_attempt_cannot_be_read(client):
    client.rest_get.side_effect = [
        {"workflow_runs": [_monitor_run(100, "2026-11-10T12:06:00Z", status="in_progress", attempt=2)]},
        GitHubError("gh api failed: HTTP 502"),
    ]

    assert find_time_since_previous_monitor_run(client, REPO, run_url=MONITOR_RUN_URL) is None


def test_find_time_since_previous_monitor_run_without_a_run_id(client):
    assert find_time_since_previous_monitor_run(client, REPO, run_url="https://run") is None
    client.rest_get.assert_not_called()


def test_find_time_since_previous_monitor_run_when_the_runs_cannot_be_read(client):
    client.rest_get.side_effect = GitHubError("gh api failed: HTTP 502")

    assert find_time_since_previous_monitor_run(client, REPO, run_url=MONITOR_RUN_URL) is None


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.find_time_since_previous_monitor_run", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_budgets_job_statuses_for_the_time_since_the_previous_run(
    mock_classify, mock_report, mock_reporter, mock_previous, client, tmp_path
):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_report.return_value = []
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    mock_previous.return_value = timedelta(minutes=9)

    _reconcile_with_reporter(client, tmp_path)

    assert mock_reporter.call_args.kwargs["budget"] == compute_job_status_budget(timedelta(minutes=9))


REBASE_REQUEST = (
    "pending",
    "https://run",
    "Rebase needed: main has #1, which all pull requests must include",
)


def _flip_to_rebase_plan(state=ForkState.GREEN, ci_passed=REBASE_REQUEST):
    return Plan(
        state=state,
        add_labels=["fork ci required"],
        remove_labels=["ready for maintainer review"],
        draft=True,
        marker_comment="<!-- marker -->",
        new_comments=["nudge"],
        status=("success", "https://run", "Rebase needed"),
        ci_passed=ci_passed,
        attention=["seen"],
    )


def test_count_plan_writes():
    assert count_plan_writes(Plan()) == 0
    assert count_plan_writes(_flip_to_rebase_plan()) == 7
    assert count_plan_writes(Plan(add_labels=["a", "b"], close=True)) == 2


@pytest.mark.parametrize(
    ("plan", "budget", "expected"),
    [
        pytest.param(_flip_to_rebase_plan(), 7, _flip_to_rebase_plan(), id="within-budget"),
        pytest.param(
            _flip_to_rebase_plan(),
            6,
            Plan(state=ForkState.GREEN, ci_passed=REBASE_REQUEST, attention=["seen"]),
            id="over-budget-keeps-the-withheld-ci-passed",
        ),
        pytest.param(
            _flip_to_rebase_plan(ci_passed=("success", "https://run", "passed")),
            0,
            Plan(state=ForkState.GREEN, attention=["seen"]),
            id="over-budget-leaves-a-success",
        ),
        *(
            pytest.param(
                _flip_to_rebase_plan(state=state), 0, _flip_to_rebase_plan(state=state), id=state.value
            )
            for state in (ForkState.GATE_BYPASSED, ForkState.GATE_MODIFIED, ForkState.CLOSED)
        ),
    ],
)
def test_limit_plan(plan, budget, expected):
    assert limit_plan(plan, budget) == expected


@pytest.mark.parametrize(
    "plan",
    [
        pytest.param(Plan(state=ForkState.GREEN), id="no-writes"),
        pytest.param(Plan(state=ForkState.GREEN, ci_passed=REBASE_REQUEST), id="only-the-withheld-ci-passed"),
    ],
)
def test_limit_plan_returns_a_plan_it_keeps_whole_past_the_budget(plan):
    assert limit_plan(plan, -1) is plan


@pytest.mark.parametrize(
    ("since_previous_run", "expected"),
    [
        pytest.param(None, 20, id="no-previous-run"),
        pytest.param(timedelta(minutes=9), 36, id="late-schedule"),
        pytest.param(timedelta(hours=2), 40, id="capped"),
        pytest.param(timedelta(minutes=-1), 0, id="clock-skew"),
    ],
)
def test_compute_plan_write_budget(since_previous_run, expected):
    assert compute_plan_write_budget(since_previous_run) == expected


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.find_time_since_previous_monitor_run", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_scales_the_plan_budget_with_the_time_since_the_previous_run(
    mock_classify, mock_since, mock_reporter, client, tmp_path
):
    mock_classify.side_effect = lambda *args, **kwargs: _flip_to_rebase_plan()
    mock_since.return_value = timedelta(minutes=3)
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(*(_pr_node(n, headRepository={"nameWithOwner": "someone/airflow"}) for n in (1, 2))),
        _search_result(),
        {"pr0": {"object": None}, "pr1": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.return_value = {"state": "active"}

    run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )

    # 3 minutes of 240 an hour is 12 writes: the first plan's 7, then only the second's `CI passed`.
    client.add_labels.assert_called_once_with(1, ["fork ci required"])
    assert [(c.args[0], c.kwargs.get("context")) for c in client.set_status.call_args_list] == [
        (1, None),
        (1, "CI passed"),
        (2, "CI passed"),
    ]


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.compute_plan_write_budget", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_leaves_changes_past_the_plan_budget_for_the_next_run(
    mock_classify, mock_reporter, mock_plan_budget, client, tmp_path
):
    mock_plan_budget.return_value = 8
    mock_classify.side_effect = lambda *args, **kwargs: _flip_to_rebase_plan()
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(*(_pr_node(n, headRepository={"nameWithOwner": "someone/airflow"}) for n in (1, 2))),
        _search_result(),
        {"pr0": {"object": None}, "pr1": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.return_value = {"state": "active"}

    run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )

    client.add_labels.assert_called_once_with(1, ["fork ci required"])
    assert [(c.args[0], c.kwargs.get("context")) for c in client.set_status.call_args_list] == [
        (1, None),
        (1, "CI passed"),
        (2, "CI passed"),
    ]


def test_count_jobs():
    jobs = [
        _fork_job("A"),
        _fork_job("B"),
        _fork_job("C", conclusion="failure"),
        _fork_job("D", conclusion="skipped"),
        _fork_job("E", status="in_progress", conclusion=None),
        _fork_job("F", conclusion="cancelled"),
        _fork_job("G", status="in_progress", conclusion="cancelled"),
        _fork_job("Platform: AMD"),
        _fork_job("CI passed", conclusion="cancelled"),
    ]

    assert count_jobs(jobs) == JobCounts(passed=2, cancelled=1)


@pytest.mark.parametrize(
    ("fork", "read_jobs", "jobs_reported", "expected"),
    [
        pytest.param(COMPLETED_RUN, {1: [_fork_job("A")]}, None, JobCounts(1), id="read"),
        pytest.param(
            COMPLETED_RUN, {1: [_fork_job("A")]}, "1:1:FAILURE:9:3", JobCounts(1), id="read-wins-over-the-key"
        ),
        pytest.param(COMPLETED_RUN, {}, "1:1:FAILURE:9:3", JobCounts(9, 3), id="from-the-recorded-key"),
        pytest.param(COMPLETED_RUN, {}, "1:1:FAILURE", None, id="key-recorded-before-the-counts"),
        pytest.param(COMPLETED_RUN, {}, "1:1:FAILURE:9:x", None, id="malformed-key"),
        pytest.param(COMPLETED_RUN, {}, None, None, id="not-read"),
        pytest.param(COMPLETED_RUN, {1: None}, None, None, id="read-failed"),
        pytest.param(ForkObservation(), {1: [_fork_job("A")]}, "1:1:FAILURE:9:3", None, id="no-run"),
    ],
)
def test_find_job_counts(fork, read_jobs, jobs_reported, expected):
    assert find_job_counts(fork, read_jobs, jobs_reported) == expected


def test_job_status_reporter_counts_cancelled_jobs_instead_of_posting_them(client):
    failed_before = {
        "context": f"{JOB_STATUS_CONTEXT_PREFIX}Helm tests",
        "state": "failure",
        "target_url": "https://job/Helm tests",
        "description": "Failed in the fork - see Details",
    }
    _reporter_client(
        client,
        [
            _fork_job("Unit", conclusion="failure"),
            _fork_job("Helm tests", conclusion="cancelled"),
            _fork_job("MySQL tests", conclusion="cancelled"),
        ],
        [failed_before],
    )

    key = JobStatusReporter(client, repo=REPO).report(_pr(), COMPLETED_RUN)

    assert key == "1:1:FAILURE:0:2"
    # One status for the cancelled jobs; the earlier failure of a job the run cancelled is kept rather
    # than marked as not in the run.
    assert [c.args[2:] + (c.kwargs["context"],) for c in client.set_status.call_args_list] == [
        ("failure", RUN_URL, "2 jobs cancelled in the fork - see Details", CANCELLED_JOBS_CONTEXT),
        (
            "failure",
            "https://job/Unit",
            "Failed in the fork - see Details",
            f"{JOB_STATUS_CONTEXT_PREFIX}Unit",
        ),
    ]


@pytest.mark.parametrize(
    ("current", "posted"),
    [
        pytest.param((), [], id="nothing-cancelled-before"),
        pytest.param(
            [
                {
                    "context": CANCELLED_JOBS_CONTEXT,
                    "state": "failure",
                    "target_url": "https://github.com/someone/airflow/actions/runs/0",
                    "description": "3 jobs cancelled in the fork - see Details",
                }
            ],
            [("success", RUN_URL, "No jobs cancelled in the latest fork run")],
            id="cleared-after-a-re-run",
        ),
        pytest.param(
            [
                {
                    "context": CANCELLED_JOBS_CONTEXT,
                    "state": "success",
                    "target_url": "https://github.com/someone/airflow/actions/runs/0",
                    "description": "No jobs cancelled in the latest fork run",
                }
            ],
            [],
            id="already-cleared",
        ),
    ],
)
def test_job_status_reporter_posts_the_cancelled_jobs_status_only_when_needed(client, current, posted):
    _reporter_client(client, [_fork_job("A")], current)

    JobStatusReporter(client, repo=REPO).report(_pr(), COMPLETED_RUN)

    assert [c.args[2:] for c in client.set_status.call_args_list] == posted


def test_build_job_statuses_treats_contexts_case_insensitively():
    statuses = build_job_statuses(
        [_fork_job("Tests", conclusion="failure", url="bad"), _fork_job("tests", url="ok")]
    )

    assert statuses == {
        f"{JOB_STATUS_CONTEXT_PREFIX}Tests": ("failure", "bad", "Failed in the fork - see Details")
    }


def test_job_status_reporter_compares_contexts_case_insensitively(client):
    posted = {
        "context": f"{JOB_STATUS_CONTEXT_PREFIX}TESTS",
        "state": "failure",
        "target_url": "https://job/Tests",
        "description": "Failed in the fork - see Details",
    }
    _reporter_client(client, [_fork_job("Tests", conclusion="failure")], [posted])

    assert JobStatusReporter(client, repo=REPO).report(_pr(), COMPLETED_RUN) == "1:1:FAILURE:0:0"
    client.set_status.assert_not_called()


@pytest.mark.parametrize(
    ("marker", "workflow_state", "expected_text"),
    [
        pytest.param(_marker("setup_required"), "active", "Author's turn: push a new commit", id="nudge"),
        pytest.param(
            _marker("awaiting_push"),
            "disabled_manually",
            "Author's turn: enable CI in your fork again",
            id="workflow-disabled",
        ),
    ],
)
def test_new_comment_is_posted_before_the_state_comment_records_the_state(
    client, marker, workflow_state, expected_text
):
    pr = _pr(marker=marker, marker_comment_id=5)
    plan, _, _ = _classify(pr, ForkObservation(workflow_state=workflow_state))
    client.create_comment.side_effect = GitHubError("gh api failed: HTTP 500")

    with pytest.raises(GitHubError):
        apply_plan(client, pr, plan)

    assert expected_text in client.create_comment.call_args.args[1]
    client.update_comment.assert_not_called()


@pytest.mark.parametrize(
    "jobs",
    [
        pytest.param([_job("Fork only"), _job("Also fork only")], id="all-skipped"),
        pytest.param([_job("Fork only", "cancelled", started=False)], id="cancelled-before-a-runner-took-it"),
    ],
)
def test_finder_ignores_an_added_workflow_whose_jobs_did_not_run(client, jobs):
    run = _run(9, path=".github/workflows/fork-only.yml", minutes=1)
    finder = _finder(client, [run], jobs=jobs)

    assert finder.find(_pr()) is None


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.BypassFinder", autospec=True)
def test_run_reconcile_reports_ambiguous_runs(mock_finder, client, tmp_path):
    output = tmp_path / "slack-message.json"
    client.graphql.side_effect = [_search_result(), _search_result(), _search_result(), _search_result()]
    mock_finder.return_value.incomplete = None
    mock_finder.return_value.ambiguous = [(42, "could also belong to #43")]

    has_alerts = run_reconcile(
        client, CONFIG, now=NOW, run_url="https://run", output_file=output, workflows_dir=tmp_path
    )

    assert has_alerts is True
    assert "|#42>: could also belong to #43" in output.read_text()


@pytest.mark.parametrize(
    ("base_ref", "rest_get", "expected"),
    [
        pytest.param("main", None, True, id="default-branch"),
        pytest.param("v2-10-test", _contents({}), False, id="no-gate"),
        pytest.param("v3-1-test", GitHubError("gh api failed: HTTP 500"), True, id="unreadable"),
        pytest.param(
            "v3-1-test", _contents({(GATE_FILES[1], "v3-1-test"): "# gate\n"}), True, id="half-gate"
        ),
    ],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.BypassFinder", autospec=True)
def test_run_reconcile_tells_the_finder_which_bases_are_gated(
    mock_finder, client, tmp_path, base_ref, rest_get, expected
):
    client.graphql.side_effect = [_search_result(), _search_result(), _search_result(), _search_result()]
    mock_finder.return_value.incomplete = None
    mock_finder.return_value.ambiguous = []
    run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )
    client.rest_get.side_effect = rest_get

    assert mock_finder.call_args.kwargs["is_gated_base"](base_ref) is expected


def test_a_change_to_the_gate_closes():
    pr = _pr(is_draft=False, labels=("fork ci required", "ready for maintainer review"))

    plan, _, _ = _classify(pr, GREEN, gate_change="it changes `x`")

    assert plan.state == ForkState.GATE_MODIFIED
    assert plan.close is True
    assert plan.draft is None
    assert plan.remove_labels == ["ready for maintainer review"]
    assert plan.status == (
        "error",
        "https://github.com/apache/airflow/pull/42/files",
        "Author's turn: remove the change to the fork CI gate",
    )
    assert "changes the fork CI gate: it changes `x`" in plan.new_comments[0]
    assert '"state": "gate_modified"' in plan.marker_comment
    assert len(plan.attention) == 1


@pytest.mark.parametrize(
    ("pr_overrides", "checked"),
    [
        pytest.param({}, True, id="new-pull-request"),
        pytest.param({"marker": _marker("running", sha="older")}, True, id="new-head-commit"),
        pytest.param(
            {"marker": _marker("running", gate_checked=True)}, False, id="head-commit-already-checked"
        ),
        pytest.param({"marker": _marker("running")}, True, id="marker-from-before-the-check"),
        pytest.param(
            {"marker": _marker("gate_modified", days_ago=1), "last_reopened_at": NOW},
            True,
            id="reopened-by-maintainer",
        ),
        pytest.param(
            {"author_association": "MEMBER", "labels": ("fork ci required", "use fork ci")},
            False,
            id="committer-on-fork-ci",
        ),
        pytest.param({"marker": _marker("released")}, True, id="released-without-a-check"),
        pytest.param({"marker": _marker("ungated")}, True, id="ungated-without-a-check"),
        pytest.param(
            {
                "marker": _marker("running", days_ago=1, gate_checked=True),
                "last_base_change_at": NOW - timedelta(hours=1),
            },
            True,
            id="retargeted-since",
        ),
    ],
)
def test_gate_change_is_checked_once_per_head_commit(pr_overrides, checked):
    find = mock.Mock(return_value=None)
    classify(
        _pr(**pr_overrides),
        GREEN,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        find_gate_change=find,
    )

    assert find.called is checked


def test_unfinished_gate_change_closure_is_retried():
    plan, _, _ = _classify(_pr(marker=_marker("gate_modified", days_ago=1)), GREEN, gate_change=None)

    assert plan.state == ForkState.GATE_MODIFIED
    assert plan.close is True
    assert "Closing this pull request because it changes the fork CI gate." in plan.new_comments[0]


def test_author_reopen_allowed_when_gate_change_removed():
    pr = _pr(
        marker=_marker("gate_modified", days_ago=1),
        last_reopened_by_anyone_at=NOW,
    )
    plan, _, _ = _classify(pr, GREEN, gate_change=None)

    assert plan.state == ForkState.GREEN
    assert plan.close is False


def test_author_reopen_reclosed_when_gate_change_remains():
    pr = _pr(
        marker=_marker("gate_modified", days_ago=1),
        last_reopened_by_anyone_at=NOW,
    )
    plan, _, _ = _classify(
        pr, GREEN, gate_change="it changes `dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py`"
    )

    assert plan.state == ForkState.GATE_MODIFIED
    assert plan.close is True
    assert (
        "changes the fork CI gate: it changes `dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py`"
        in plan.new_comments[0]
    )


PILOT_BASE = "enabled = true\n[pilot]\nother = 2026-10-01T00:00:00Z\n"


@pytest.mark.parametrize(
    ("head_text", "expected"),
    [
        pytest.param(
            "enabled = true\n[pilot]\nother = 2026-10-01T00:00:00Z\nSomeone = 2026-12-01T00:00:00Z\n",
            True,
            id="adds-own-entry",
        ),
        pytest.param("enabled = true\n", False, id="removes-another-entry"),
        pytest.param(
            "enabled = false\n[pilot]\nother = 2026-10-01T00:00:00Z\nsomeone = 2026-12-01T00:00:00Z\n",
            False,
            id="also-switches-the-gate-off",
        ),
        pytest.param("enabled = [", False, id="unparsable"),
        pytest.param("pilot = []\n", False, id="wrong-shape"),
        pytest.param(None, False, id="deleted"),
    ],
)
def test_is_own_pilot_change(head_text, expected):
    assert is_own_pilot_change(PILOT_BASE, head_text, "someone") is expected


CI_AMD = """
on: [push, pull_request]
jobs:
  gate:
    steps: [{run: gate}]
  build-info:
    needs: [gate]
    if: needs.gate.outputs.project-ci == 'true'
  tests:
    name: ${{ matrix.suite }} tests
    strategy: {matrix: {suite: [core, providers]}}
    needs: [build-info]
    steps: [{run: tests}]
  ci-passed:
    name: ${{ (needs.build-info.result == 'skipped' && 'CI passed (project CI not run)') || 'CI passed' }}
    if: always()
    needs: [gate, build-info, tests]
    steps: [{run: check}]
"""


GATE_JOB_CHANGE = (
    "it changes the `gate` job of `.github/workflows/ci-amd.yml`, a job that runs when the gate "
    "leaves a pull request to fork CI, the name of a job, or the workflow-level triggers or "
    "settings they run with"
)


def _gate_change_finder(client, head_files, base_files=None):
    base_files = {
        ".github/workflows/ci-amd.yml": CI_AMD,
        ".github/fork-ci-gate.toml": PILOT_BASE,
        **(base_files or {}),
    }

    def rest_get(path, paginate=False, items_key=None):
        if "/compare/" in path:
            return {"merge_base_commit": {"sha": "merge-base"}}
        repo_name, rest = path.removeprefix("repos/").split("/contents/")
        name, ref = rest.split("?ref=")
        files = base_files if (repo_name, ref) == (REPO, "merge-base") else head_files
        if name not in files:
            raise GitHubError("gh api failed: HTTP 404: Not Found")
        return {"content": base64.b64encode(files[name].encode()).decode()}

    client.rest_get.side_effect = rest_get
    return GateChangeFinder(client, repo=REPO)


@pytest.mark.parametrize(
    ("changed", "head_files", "expected"),
    [
        pytest.param(
            [{"filename": "dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py"}],
            {},
            "it changes `dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py`",
            id="gate-code",
        ),
        pytest.param(
            [{"filename": "docs/x.yml", "previous_filename": ".github/workflows/fork-ci-monitor.yml"}],
            {},
            "it changes `.github/workflows/fork-ci-monitor.yml`",
            id="monitor-moved-away",
        ),
        pytest.param(
            [{"filename": "dev/breeze/src/airflow_breeze/utils/fork_ci_reconcile.py"}],
            {},
            "it changes `dev/breeze/src/airflow_breeze/utils/fork_ci_reconcile.py`",
            id="reconciler-code-protected",
        ),
        pytest.param(
            [{"filename": ".github/fork-ci-gate.toml"}],
            {".github/fork-ci-gate.toml": "enabled = false\n"},
            "it changes `.github/fork-ci-gate.toml` beyond the author's own `[pilot]` entry",
            id="gate-config",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {".github/workflows/ci-amd.yml": CI_AMD.replace("[gate]", "[]")},
            GATE_JOB_CHANGE,
            id="gate-unwired",
        ),
        pytest.param(
            [{"filename": ".github/fork-ci-gate.toml"}, {"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/fork-ci-gate.toml": (
                    "enabled = true\n[pilot]\nother = 2026-10-01T00:00:00Z\nsomeone = 2026-12-01T00:00:00Z\n"
                ),
                ".github/workflows/ci-amd.yml": CI_AMD.replace("run: tests", "run: more-tests"),
            },
            None,
            id="own-pilot-entry-and-other-ci-change",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {".github/workflows/ci-amd.yml": "jobs: [broken"},
            GATE_JOB_CHANGE,
            id="workflow-unparsable",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {".github/workflows/ci-amd.yml": "jobs: [one, two]\n"},
            GATE_JOB_CHANGE,
            id="jobs-not-a-mapping",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {".github/workflows/ci-amd.yml": "defaults:\n  run:\n    working-directory: /tmp\n" + CI_AMD},
            GATE_JOB_CHANGE,
            id="workflow-defaults",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {".github/workflows/ci-amd.yml": CI_AMD.replace("needs: [build-info]", "needs: []")},
            GATE_JOB_CHANGE,
            id="job-freed-from-the-gate",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/workflows/ci-amd.yml": CI_AMD.replace(
                    "'CI passed (project CI not run)'", "'CI passed'"
                )
            },
            GATE_JOB_CHANGE,
            id="ci-passed-renamed",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/workflows/ci-amd.yml": CI_AMD
                + "  extra:\n    name: CI passed\n    needs: [gate]\n    steps: [{run: check}]\n"
            },
            GATE_JOB_CHANGE,
            id="job-run-when-gated-added",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/workflows/ci-amd.yml": CI_AMD.replace(
                    "needs: [build-info]\n    steps: [{run: tests}]",
                    "needs: [build-info]\n    if: always()\n    steps: [{run: tests}]",
                )
            },
            GATE_JOB_CHANGE,
            id="job-made-to-run-when-gated",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/workflows/ci-amd.yml": CI_AMD.replace(
                    "needs: [build-info]\n    steps: [{run: tests}]",
                    "needs: [build-info]\n    if: Success() || true\n    steps: [{run: tests}]",
                )
            },
            GATE_JOB_CHANGE,
            id="job-made-to-run-when-gated-by-explicit-success",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {".github/workflows/ci-amd.yml": CI_AMD.replace("${{ matrix.suite }} tests", "CI passed")},
            GATE_JOB_CHANGE,
            id="skipped-job-renamed",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {".github/workflows/ci-amd.yml": CI_AMD.replace("[core, providers]", "[core, CI passed]")},
            GATE_JOB_CHANGE,
            id="matrix-of-expression-name-changed",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/workflows/ci-amd.yml": CI_AMD
                + "  after-ci-passed:\n    needs: [ci-passed]\n    steps: [{run: publish}]\n"
            },
            GATE_JOB_CHANGE,
            id="job-needing-only-a-job-run-when-gated",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/workflows/ci-amd.yml": CI_AMD.replace(
                    "steps: [{run: gate}]", "steps: &s [{run: gate}]"
                ).replace("steps: [{run: tests}]", "steps: *s")
            },
            GATE_JOB_CHANGE,
            id="yaml-alias",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/workflows/ci-amd.yml": CI_AMD
                + "  1:\n    steps: [{run: a}]\n  '1':\n    steps: [{run: b}]\n"
            },
            GATE_JOB_CHANGE,
            id="job-ids-alike-as-strings",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/workflows/ci-amd.yml": CI_AMD
                + "".join(f"  j{i}:\n    needs: [j{i + 1}]\n" for i in range(3000))
                + "  j3000:\n    needs: [build-info]\n"
            },
            GATE_JOB_CHANGE,
            id="needs-chain-deeper-than-the-recursion-limit",
        ),
        pytest.param(
            [{"filename": ".github/workflows/ci-amd.yml"}],
            {
                ".github/workflows/ci-amd.yml": CI_AMD.replace(
                    "[push, pull_request]", "[push, pull_request, issue_comment]"
                )
            },
            GATE_JOB_CHANGE,
            id="trigger-added",
        ),
        pytest.param(
            [{"filename": f"airflow-core/f{i}.py"} for i in range(3000)],
            {},
            "it changes 3000 or more files, more than GitHub lists, so the gate cannot be checked",
            id="listing-at-cap",
        ),
    ],
)
def test_gate_change_finder(client, changed, head_files, expected):
    finder = _gate_change_finder(client, head_files)

    assert finder.find(_pr(), lambda: changed) == expected


@pytest.mark.parametrize(
    ("pr_overrides", "gate_checked"),
    [
        pytest.param({}, True, id="checked"),
        pytest.param(
            {"author_association": "MEMBER", "labels": ("fork ci required", "use fork ci")},
            False,
            id="exempt-with-use-fork-ci",
        ),
    ],
)
def test_marker_records_whether_the_gate_was_checked(pr_overrides, gate_checked):
    plan, _, _ = _classify(_pr(**pr_overrides), ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL))

    assert ('"gate_checked": true' in plan.marker_comment) is gate_checked


NEWLY_GATED = {**_pr_node(1), "labels": {"nodes": []}}


def _graphql_after_gating_pull_request_1(*, listed: list[dict], by_number: dict | Exception | None):
    def graphql(query, variables=None, *, allow_partial=False):
        if "pullRequest(number:" in query:
            if by_number is None:
                raise AssertionError("read by number although the search listed it")
            if isinstance(by_number, Exception):
                raise by_number
            return by_number
        if "q" not in variables:
            return {f"pr{key[1:]}": {"object": None} for key in variables if key.startswith("s")}
        if "updated:>=" in variables["q"]:
            return _search_result(NEWLY_GATED)
        if variables["q"] == f'repo:{REPO} is:pr is:open label:"fork ci required"':
            return _search_result(*listed)
        return _search_result()

    return graphql


def _rest_get_for_pull_request_1(path, paginate=False, items_key=None):
    if path.endswith("/actions/workflows/ci-amd.yml"):
        return {"state": "active"}
    if path == f"repos/{REPO}/pulls/1/files?per_page=100":
        return []
    if path == f"repos/{REPO}/pulls/1":
        return {"head": {"sha": "sha1"}, "base": {"ref": "main"}}
    raise AssertionError(path)


@pytest.mark.parametrize(
    ("listed", "by_number", "commented"),
    [
        pytest.param(
            [], {"repository": {"pr0": {**_pr_node(1), "state": "OPEN"}}}, [1], id="not-yet-listed-by-search"
        ),
        pytest.param([_pr_node(1)], None, [1], id="listed-by-search"),
        pytest.param(
            [], {"repository": {"pr0": {**_pr_node(1), "state": "CLOSED"}}}, [], id="closed-since-labelled"
        ),
        pytest.param([], {"repository": {"pr0": None}}, [], id="deleted-since-labelled"),
        pytest.param([], {"repository": None}, [], id="repository-not-resolved"),
    ],
)
def test_run_reconcile_reconciles_pull_requests_labelled_in_the_same_run(
    client, tmp_path, listed, by_number, commented
):
    client.graphql.side_effect = _graphql_after_gating_pull_request_1(listed=listed, by_number=by_number)
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.side_effect = _rest_get_for_pull_request_1

    has_alerts = run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )

    assert has_alerts is False
    client.add_labels.assert_called_once_with(1, ["fork ci required"])
    assert [call.args[0] for call in client.create_comment.call_args_list] == commented


def test_run_reconcile_leaves_pull_requests_it_cannot_read_for_the_next_run(client, tmp_path):
    client.graphql.side_effect = _graphql_after_gating_pull_request_1(
        listed=[], by_number=GitHubError("gh api failed: HTTP 502")
    )
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.side_effect = _rest_get_for_pull_request_1

    has_alerts = run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )

    assert has_alerts is False
    client.create_comment.assert_not_called()


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.PASS_TWO_PAGE_SIZE", 2)
def test_fetch_open_pull_requests_reads_in_batches(client):
    client.graphql.side_effect = [
        {"repository": {"pr0": {"number": 1, "state": "OPEN"}, "pr1": {"number": 2, "state": "OPEN"}}},
        {"repository": {"pr0": {"number": 3, "state": "OPEN"}}},
    ]

    nodes = fetch_open_pull_requests(client, [1, 2, 3], repo=REPO)

    assert [node["number"] for node in nodes] == [1, 2, 3]
    queries = [call.args[0] for call in client.graphql.call_args_list]
    assert "pr1: pullRequest(number: 2)" in queries[0]
    assert "pr0: pullRequest(number: 3)" in queries[1]
    assert "number: 3" not in queries[0]


def test_run_reconcile_retries_a_pull_request_whose_head_moved(client, tmp_path):
    output = tmp_path / "slack-message.json"
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1)),
        _search_result(),
        {"pr0": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, paginate=False, items_key=None):
        if path.endswith("/actions/workflows/ci-amd.yml"):
            return {"state": "active"}
        if path == f"repos/{REPO}/pulls/1/files?per_page=100":
            return []
        if path == f"repos/{REPO}/pulls/1":
            return {"head": {"sha": "moved"}, "base": {"ref": "main"}}
        raise AssertionError(path)

    client.rest_get.side_effect = rest_get

    has_alerts = run_reconcile(
        client, CONFIG, now=NOW, run_url="https://run", output_file=output, workflows_dir=tmp_path
    )

    assert has_alerts is False
    client.set_status.assert_not_called()
    client.create_comment.assert_not_called()


@pytest.mark.parametrize(
    ("fails", "job_status_budget"),
    [
        pytest.param(False, compute_job_status_budget(None) - 2, id="reported"),
        pytest.param(True, compute_job_status_budget(None) - MAX_CI_RUN_STARTED_PER_RUN, id="fails"),
    ],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_marks_older_pilot_pull_requests_and_reports_project_ci_runs(
    mock_classify, mock_report, mock_reporter, client, tmp_path, fails, job_status_budget
):
    config = dataclasses.replace(CONFIG, pilot={"someone": datetime(2026, 11, 2, tzinfo=UTC)})
    mock_classify.return_value = Plan(state=ForkState.AWAITING_PUSH)
    mock_report.side_effect = GitHubError("gh api failed: HTTP 502") if fails else None
    mock_report.return_value = [7, 8]
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1)),
        {"pr0": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, paginate=False, items_key=None):
        if path.endswith("/actions/workflows/ci-amd.yml"):
            return {"state": "active"}
        raise AssertionError(path)

    client.rest_get.side_effect = rest_get
    output = tmp_path / "s.json"

    has_alerts = run_reconcile(
        client, config, now=NOW, run_url="https://run", output_file=output, workflows_dir=tmp_path
    )

    assert mock_classify.call_args.args[0].ci_run_at == datetime(2026, 11, 2, tzinfo=UTC)
    mock_report.assert_called_once_with(client, repo=REPO, skip={1})
    mock_reporter.assert_called_once_with(
        client, repo=REPO, budget=job_status_budget, alert_delays_as_of=NOW, read_jobs={}
    )
    assert has_alerts is fails
    if fails:
        assert "reporting `CI run started` for project CI failed: GitHubError: HTTP 502" in output.read_text()


@pytest.mark.parametrize(
    ("config_overrides", "author", "expected_ci_run_at", "expected_pilot_joined_at"),
    [
        pytest.param(
            {"enabled": False}, "pilot-user", JOINED, JOINED, id="project-ci-allowed-before-joining"
        ),
        pytest.param({}, "pilot-user", JOINED, None, id="already-gated-as-external"),
        pytest.param({"enabled": False}, "someone", None, None, id="not-a-pilot"),
        pytest.param(
            {"enabled": False, "pilot": {"pilot-user": NOW + timedelta(days=1)}},
            "pilot-user",
            None,
            None,
            id="joining-later",
        ),
    ],
)
def test_mark_older_pilot_pull_request(
    config_overrides, author, expected_ci_run_at, expected_pilot_joined_at
):
    config = dataclasses.replace(CONFIG, **{"pilot": {"pilot-user": JOINED}, **config_overrides})

    marked = mark_older_pilot_pull_request(_pr(author_login=author), config, repo=REPO, now=NOW)

    assert (marked.ci_run_at, marked.pilot_joined_at) == (expected_ci_run_at, expected_pilot_joined_at)


def test_gate_protected_paths_includes_all_five_files():
    expected = {
        "dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py",
        "dev/breeze/src/airflow_breeze/utils/fork_ci_github.py",
        "dev/breeze/src/airflow_breeze/utils/fork_ci_messages.py",
        "dev/breeze/src/airflow_breeze/utils/fork_ci_reconcile.py",
        ".github/workflows/fork-ci-monitor.yml",
    }
    assert expected == GATE_PROTECTED_PATHS


@pytest.mark.parametrize(
    ("login", "expected"),
    [
        ("github-actions", True),
        ("github-actions[bot]", True),
        ("airflow-triage-bot", True),
        ("Airflow-Triage-Bot", True),
        ("codecov", True),
        ("codecov[bot]", True),
        ("Codecov[Bot]", True),
        ("dependabot", True),
        ("dependabot[bot]", True),
        ("asf-ci[bot]", True),
        ("asfbot", True),
        ("ASFBot", True),
        ("custom-linter[bot]", True),
        ("ayushmeel", False),
        ("potiuk", False),
        ("", False),
        (None, False),
    ],
)
def test_is_bot(login, expected):
    assert _is_bot(login) is expected


def test_setup_required_inactivity_clock_resets_on_new_commit_sha():
    pr = _pr(
        marker=_marker("setup_required", days_ago=7, sha="old_sha"),
        head_sha="new_sha",
    )
    plan, _, _ = _classify(pr, ForkObservation(workflow_state="disabled_fork"))

    assert plan.close is False
    assert plan.state == ForkState.SETUP_REQUIRED


def test_setup_required_inactivity_clock_resets_on_recent_human_comment():
    pr = _pr(
        marker=_marker("setup_required", days_ago=7),
        last_comment_at=NOW - timedelta(days=2),
    )
    plan, _, _ = _classify(pr, ForkObservation(workflow_state="disabled_fork"))

    assert plan.close is False
    assert plan.state == ForkState.SETUP_REQUIRED


def test_parse_pull_request_tracks_reviews_and_comments():
    node = _pr_node(
        1,
        latestReviews={
            "nodes": [
                {
                    "createdAt": "2026-11-05T00:00:00Z",
                    "author": {"login": "reviewer"},
                    "comments": {
                        "nodes": [
                            {
                                "createdAt": "2026-11-06T12:00:00Z",
                                "author": {"login": "code-suggester"},
                            },
                            {
                                "createdAt": "2026-11-09T00:00:00Z",
                                "author": {"login": "codecov[bot]"},
                            },
                        ]
                    },
                }
            ]
        },
        latestComments={
            "nodes": [
                {
                    "createdAt": "2026-11-07T00:00:00Z",
                    "author": {"login": "human-author"},
                },
                {
                    "createdAt": "2026-11-08T00:00:00Z",
                    "author": {"login": "Airflow-Triage-Bot"},
                },
            ]
        },
    )
    pr = parse_pull_request(node)
    assert pr.last_comment_at == datetime(2026, 11, 7, 0, 0, tzinfo=UTC)


def test_fetch_fork_observations_orders_by_created_at_and_run_attempt(client):
    pr = parse_pull_request(_pr_node(1, head_repo="someone/my-airflow", head_sha="sha1"))
    client.graphql.return_value = {
        "pr0": {
            "object": {
                "checkSuites": {
                    "nodes": [
                        {
                            "createdAt": "2026-11-02T00:00:00Z",
                            "updatedAt": "2026-11-02T00:30:00Z",
                            "status": "COMPLETED",
                            "conclusion": "FAILURE",
                            "workflowRun": {
                                "databaseId": 88,
                                "runAttempt": 1,
                                "url": "attempt-1",
                                "event": "workflow_dispatch",
                                "workflow": {"resourcePath": "/x/ci-amd.yml"},
                            },
                        },
                        {
                            "createdAt": "2026-11-02T00:00:00Z",
                            "updatedAt": "2026-11-02T00:50:00Z",
                            "status": "COMPLETED",
                            "conclusion": "SUCCESS",
                            "workflowRun": {
                                "databaseId": 88,
                                "runAttempt": 2,
                                "url": "attempt-2",
                                "event": "workflow_dispatch",
                                "workflow": {"resourcePath": "/x/ci-amd.yml"},
                            },
                        },
                    ]
                }
            }
        }
    }

    observations = fetch_fork_observations(client, [pr])
    assert observations[1].run_attempt == 2
    assert observations[1].suite_conclusion == "SUCCESS"
    assert observations[1].run_url == "attempt-2"


def test_older_pilot_pull_request_stays_checked_for_tampering_after_its_gated_run_is_deleted():
    config = dataclasses.replace(CONFIG, enabled=False, pilot={"someone": JOINED})

    _, find_bypass, _ = _classify(
        mark_older_pilot_pull_request(_pr(), config, repo=REPO, now=NOW), GREEN, config=config
    )

    assert find_bypass.called


@pytest.mark.parametrize(
    ("resources", "logged"),
    [
        pytest.param(
            {"core": {"remaining": 900, "limit": 1000}, "graphql": {"remaining": 990, "limit": 1000}},
            "core 900/1000, graphql 990/1000",
            id="read",
        ),
        pytest.param(
            GitHubError("gh api failed: HTTP 500"), "Could not read the rate limits", id="unreadable"
        ),
    ],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.console_print", autospec=True)
def test_log_rate_limits(mock_print, client, resources, logged):
    client.rest_get.side_effect = (
        [resources] if isinstance(resources, Exception) else [{"resources": resources}]
    )

    log_rate_limits(client)

    client.rest_get.assert_called_once_with("rate_limit")
    assert logged in mock_print.call_args.args[0]


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_reports_rate_limiting_only_when_it_persists(
    mock_classify, mock_reporter, client, tmp_path
):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    client.dry_run = False
    reported_file = tmp_path / "reported.json"
    reported_file.write_text("{}")
    alerts = []
    for rate_limited in (1, 0, *[3] * RATE_LIMITED_RUNS_BEFORE_ALERT):
        client.rate_limited = rate_limited
        alerts.append(_reconcile_with_reporter(client, tmp_path, reported_file=reported_file))

    assert alerts == [*[False] * (RATE_LIMITED_RUNS_BEFORE_ALERT + 1), True]
    assert RATE_LIMITED_NOTE in (tmp_path / "s.json").read_text()
    assert json.loads(reported_file.read_text())["rate_limited_runs"] == RATE_LIMITED_RUNS_BEFORE_ALERT


@pytest.mark.parametrize(
    ("completed_minutes_ago", "delayed"),
    [
        pytest.param(61, True, id="finished-over-an-hour-ago"),
        pytest.param(30, False, id="finished-recently"),
        pytest.param(None, False, id="still-running"),
    ],
)
def test_job_status_reporter_reports_statuses_deferred_long_after_the_run_finished(
    client, completed_minutes_ago, delayed
):
    fork = dataclasses.replace(
        COMPLETED_RUN,
        completed_at=None
        if completed_minutes_ago is None
        else NOW - timedelta(minutes=completed_minutes_ago),
    )
    reporter = JobStatusReporter(client, repo=REPO, budget=0, alert_delays_as_of=NOW)

    assert reporter.report(_pr(), fork) is None

    assert reporter.deferred == [42]
    assert reporter.delayed == (
        [
            (
                42,
                f"job statuses of fork run {fork.run_url} are still not all posted more than 1:00:00 after it finished",
            )
        ]
        if delayed
        else []
    )


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_reports_delayed_job_statuses_as_attention_items(
    mock_classify, mock_reporter, client, tmp_path
):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = [1]
    mock_reporter.return_value.delayed = [(1, "job statuses of fork run R are still not all posted")]

    assert _reconcile_with_reporter(client, tmp_path) is True

    assert "job statuses of fork run R are still not all posted" in (tmp_path / "s.json").read_text()


def _passed_node(number=1, *, state=None, description=None, suites=(), oid=None):
    node = _project_node(number, status=state, suites=suites, oid=oid)
    if state:
        node["commits"]["nodes"][0]["commit"]["status"]["context"]["description"] = description
    return node


def _passed_suite(
    run_id,
    *,
    conclusion="SUCCESS",
    created="2026-11-10T10:00:00Z",
    cancelled=0,
    not_run=0,
    running=False,
    suite_cancelled=False,
    **kwargs,
):
    suite = _suite(run_id, created=created, **kwargs)
    suite["status"] = "IN_PROGRESS" if running else "COMPLETED"
    suite["conclusion"] = "CANCELLED" if suite_cancelled else None
    suite["checkRuns"] = {"nodes": [{"name": "CI passed", "conclusion": conclusion}] if conclusion else []}
    suite["cancelled"] = {"totalCount": cancelled}
    suite["notRun"] = {"totalCount": not_run}
    return suite


WAITING = (
    "pending",
    "https://github.com/apache/airflow/pull/1/checks",
    CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION,
)
PASSED = ("success", PROJECT_PASSED_URL, CI_PASSED_PROJECT_DESCRIPTION)


@pytest.mark.parametrize(
    ("node", "expected"),
    [
        pytest.param(
            _passed_node(state="SUCCESS", description=FORK_CI_PASSED_DESCRIPTION),
            WAITING,
            id="fork-success-revoked",
        ),
        pytest.param(_passed_node(), None, id="no-status-left-alone"),
        pytest.param(
            _passed_node(suites=[_passed_suite(5)]), None, id="no-status-is-not-created-after-project-ci"
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=FORK_CI_PASSED_DESCRIPTION,
                suites=[_passed_suite(5, cancelled=1)],
            ),
            PASSED,
            id="rerun-passed-next-to-the-marker-of-its-first-attempt",
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=FORK_CI_PASSED_DESCRIPTION,
                suites=[
                    _passed_suite(4, created="2026-11-10T09:00:00Z"),
                    _passed_suite(6, conclusion=None, running=True),
                ],
            ),
            WAITING,
            id="newest-run-still-running-is-not-passed",
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=FORK_CI_PASSED_DESCRIPTION,
                suites=[
                    _passed_suite(5, created="2026-11-10T09:00:00Z"),
                    _passed_suite(6, conclusion=None, suite_cancelled=True),
                ],
            ),
            ("success", "https://github.com/apache/airflow/actions/runs/5", CI_PASSED_PROJECT_DESCRIPTION),
            id="newer-empty-cancelled-run-does-not-hide-an-older-success",
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=FORK_CI_PASSED_DESCRIPTION,
                suites=[
                    _passed_suite(5, created="2026-11-10T09:00:00Z"),
                    _passed_suite(6, cancelled=1, conclusion=None),
                ],
            ),
            ("success", "https://github.com/apache/airflow/actions/runs/5", CI_PASSED_PROJECT_DESCRIPTION),
            id="newer-cancelled-run-does-not-hide-an-older-success",
        ),
        pytest.param(_passed_node(state="PENDING", description="x"), None, id="pending-left-alone"),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=FORK_CI_PASSED_DESCRIPTION,
                suites=[_passed_suite(5, conclusion=None)],
            ),
            WAITING,
            id="project-ci-still-running",
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=FORK_CI_PASSED_DESCRIPTION,
                suites=[_passed_suite(5, cancelled=1, conclusion=None)],
            ),
            WAITING,
            id="cancelled-run",
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=FORK_CI_PASSED_DESCRIPTION,
                suites=[_passed_suite(5, not_run=1, conclusion=None)],
            ),
            WAITING,
            id="project-ci-not-run",
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=FORK_CI_PASSED_DESCRIPTION,
                suites=[_passed_suite(5, event="push"), _passed_suite(6, path=".github/workflows/other.yml")],
            ),
            WAITING,
            id="not-a-ci-amd-pull-request-run",
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=FORK_CI_PASSED_DESCRIPTION,
                suites=[
                    _passed_suite(4, created="2026-11-10T09:00:00Z"),
                    _passed_suite(5, conclusion="FAILURE"),
                ],
            ),
            WAITING,
            id="latest-run-failed",
        ),
        pytest.param(
            _passed_node(state="SUCCESS", description=FORK_CI_PASSED_DESCRIPTION, suites=[_passed_suite(5)]),
            PASSED,
            id="project-ci-passed",
        ),
        pytest.param(
            _passed_node(state="PENDING", description="x", suites=[_passed_suite(5)]),
            PASSED,
            id="project-ci-passed-after-pending",
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS", description=CI_PASSED_PROJECT_DESCRIPTION, suites=[_passed_suite(5)]
            ),
            None,
            id="project-ci-success-already-posted",
        ),
        pytest.param(
            _passed_node(
                state="SUCCESS",
                description=CI_PASSED_PROJECT_DESCRIPTION,
                suites=[_passed_suite(5, conclusion="FAILURE")],
            ),
            WAITING,
            id="project-ci-rerun-failed",
        ),
        pytest.param(
            _passed_node(state="FAILURE", description=CI_PASSED_CHANGES_CI_DESCRIPTION, suites=[]),
            WAITING,
            id="failure-asking-for-the-label-waits-for-project-ci",
        ),
        pytest.param(
            _passed_node(
                state="FAILURE", description=CI_PASSED_CHANGES_CI_DESCRIPTION, suites=[_passed_suite(5)]
            ),
            PASSED,
            id="failure-asking-for-the-label-then-project-ci-passed",
        ),
        pytest.param(
            _passed_node(state="FAILURE", description="Some other failure", suites=[]),
            None,
            id="other-failure-is-kept",
        ),
        pytest.param(
            _passed_node(
                state="FAILURE",
                description=stale_ci_passed_description(STALE_BEHIND_REASON),
                suites=[_passed_suite(5)],
            ),
            None,
            id="rebase-request-is-left-to-the-up-to-date-check",
        ),
    ],
)
def test_report_project_ci_passed(client, node, expected):
    client.graphql.return_value = _search_result(node)

    assert report_project_ci_passed(client, repo=REPO, attention=[]) == ([1] if expected else [])

    if expected is None:
        client.set_status.assert_not_called()
    else:
        client.set_status.assert_called_once_with(1, "sha1", *expected, context=CI_PASSED_CONTEXT)


def test_report_project_ci_passed_limits_successes_but_not_revocations(client):
    client.graphql.return_value = _search_result(
        *(_passed_node(n, state="PENDING", description="x", suites=[_passed_suite(5)]) for n in (1, 2, 3)),
        _passed_node(4, state="SUCCESS", description=FORK_CI_PASSED_DESCRIPTION),
    )

    assert report_project_ci_passed(client, repo=REPO, attention=[], budget=2) == [1, 2, 4]
    assert 'label:"use project ci"' in client.graphql.call_args.args[1]["q"]


def test_report_project_ci_passed_keeps_going_after_an_error(client):
    client.graphql.return_value = _search_result(
        *(_passed_node(n, state="SUCCESS", description=FORK_CI_PASSED_DESCRIPTION) for n in (1, 2))
    )
    client.set_status.side_effect = [GitHubError("gh api failed: HTTP 502"), None]
    attention: list[tuple[int, str]] = []

    assert report_project_ci_passed(client, repo=REPO, attention=attention) == [2]
    assert attention == [(1, "`CI passed` not updated: GitHubError: HTTP 502")]


def _rest_for_project_ci_passed(runs, checks):
    """``rest_get`` of a commit with these workflow runs and (name, conclusion, check suite id) checks."""

    def rest_get(path, **_):
        if "/actions/runs" in path:
            assert "per_page=100" in path
            return {"workflow_runs": runs}
        assert "per_page=100" in path
        return {
            "check_runs": [
                {"name": name, "conclusion": conclusion, "check_suite": {"id": suite_id}}
                for name, conclusion, suite_id in checks
                if f"check_name={quote(name)}&" in path
            ]
        }

    return rest_get


@pytest.mark.parametrize(
    ("checks", "expected"),
    [
        pytest.param(
            [("CI passed", "success", 8)], "https://github.com/apache/airflow/actions/runs/6", id="passed"
        ),
        pytest.param([("CI passed", "failure", 8)], None, id="failed"),
        pytest.param([("CI passed", "success", 9)], None, id="check-of-another-run"),
        pytest.param(
            [("CI passed", "success", 8), ("CI passed (run cancelled)", "success", 8)],
            "https://github.com/apache/airflow/actions/runs/6",
            id="rerun-passed-next-to-the-marker-of-its-first-attempt",
        ),
        pytest.param([("CI passed", "success", 7)], None, id="newest-run-still-running-is-not-passed"),
        pytest.param(
            [("CI passed", "success", 7), ("CI passed (run cancelled)", "success", 8)],
            PROJECT_PASSED_URL,
            id="newer-cancelled-run-does-not-hide-an-older-success",
        ),
        pytest.param(
            [("CI passed", "success", 7), ("CI passed (project CI not run)", "success", 8)],
            PROJECT_PASSED_URL,
            id="newer-not-run-marker-does-not-hide-an-older-success",
        ),
    ],
)
def test_read_project_ci_passed_url(client, checks, expected):
    older = {**_run_json(5), "check_suite_id": 7, "html_url": PROJECT_PASSED_URL}
    newer = {**_run_json(6), "check_suite_id": 8}
    client.rest_get.side_effect = _rest_for_project_ci_passed([newer, older], checks)

    assert read_project_ci_passed_url(client, REPO, "sha1") == expected


@pytest.mark.parametrize(
    ("newer_status", "newer_conclusion", "expected"),
    [
        pytest.param("completed", "cancelled", PROJECT_PASSED_URL, id="newer-empty-cancelled-run"),
        pytest.param("in_progress", None, None, id="newer-run-in-progress-without-checks"),
    ],
)
def test_read_project_ci_passed_url_with_a_newer_run_without_checks(
    client, newer_status, newer_conclusion, expected
):
    older = {**_run_json(5), "check_suite_id": 7, "html_url": PROJECT_PASSED_URL}
    newer = {**_run_json(6), "check_suite_id": 8, "status": newer_status, "conclusion": newer_conclusion}
    client.rest_get.side_effect = _rest_for_project_ci_passed([newer, older], [("CI passed", "success", 7)])

    assert read_project_ci_passed_url(client, REPO, "sha1") == expected


def test_read_project_ci_passed_url_ignores_other_workflows(client):
    client.rest_get.return_value = {"workflow_runs": [_run_json(5, "other.yml")]}

    assert read_project_ci_passed_url(client, REPO, "sha1") is None


@pytest.mark.parametrize(
    ("passed", "expected"),
    [pytest.param(True, PASSED, id="found-success"), pytest.param(False, WAITING, id="none-found")],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.read_project_ci_passed_url", autospec=True)
def test_report_project_ci_passed_reads_a_head_commit_the_search_did_not_list(
    mock_read, client, passed, expected
):
    mock_read.return_value = PROJECT_PASSED_URL if passed else None
    client.graphql.return_value = _search_result(
        _passed_node(state="SUCCESS", description=FORK_CI_PASSED_DESCRIPTION, oid="older")
    )
    client.rest_get.return_value = [
        {"context": CI_PASSED_CONTEXT, "state": "success", "description": FORK_CI_PASSED_DESCRIPTION}
    ]

    report_project_ci_passed(client, repo=REPO, attention=[])

    client.set_status.assert_called_once_with(1, "sha1", *expected, context=CI_PASSED_CONTEXT)


def test_find_project_ci_label_heads(client):
    client.graphql.return_value = _search_result({"headRefOid": "a"}, {"headRefOid": "b"})

    assert find_project_ci_label_heads(client, REPO) == {"a", "b"}
    assert 'label:"use project ci"' in client.graphql.call_args.args[1]["q"]


LIVE_PULL_REQUEST = {"head": {"sha": "shared"}, "labels": []}


def _run_reconcile_with_green_pull_requests(
    client,
    tmp_path,
    *numbers,
    live=LIVE_PULL_REQUEST,
    same_branch=(),
    ci_passed=("success", RUN_URL, FORK_CI_PASSED_DESCRIPTION),
    state=ForkState.GREEN,
):
    """Reconcile gated, fork-green pull requests that all have head commit ``shared``."""
    nodes = [_pr_node(n, headRefOid="shared") for n in numbers]
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(*nodes),
        {f"pr{index}": {"object": None} for index in range(len(nodes))},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.side_effect = lambda path, **_: (
        live
        if "/pulls/" in path
        else same_branch
        if "/pulls?" in path
        else []
        if "/status" in path
        else {"state": "active"}
    )
    plan = Plan(state=state, ci_passed=ci_passed)
    with (
        mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True, return_value=plan),
        mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True) as reporter,
        mock.patch("airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started", autospec=True),
    ):
        reporter.return_value.report.return_value = None
        reporter.return_value.deferred = []
        reporter.return_value.delayed = []
        run_reconcile(
            client,
            CONFIG,
            now=NOW,
            run_url="https://run",
            output_file=tmp_path / "s.json",
            workflows_dir=tmp_path,
        )


@pytest.mark.parametrize(
    ("heads", "posted"),
    [
        pytest.param({"shared"}, False, id="head-of-a-pull-request-with-the-label"),
        pytest.param(set(), True, id="no-label"),
        pytest.param(GitHubError("HTTP 502"), False, id="heads-unknown"),
    ],
)
def test_run_reconcile_posts_no_fork_success_on_a_head_with_use_project_ci(
    mock_project_ci_heads, client, tmp_path, heads, posted
):
    # Two pull requests on one head commit: statuses belong to the commit, so one with the label
    # makes the fork success of the other one count for it.
    if isinstance(heads, Exception):
        mock_project_ci_heads.side_effect = heads
    else:
        mock_project_ci_heads.return_value = heads

    _run_reconcile_with_green_pull_requests(client, tmp_path, 1, 2)

    posted_calls = [
        c for c in client.set_status.call_args_list if c.kwargs.get("context") == CI_PASSED_CONTEXT
    ]
    assert bool(posted_calls) is posted


@pytest.mark.parametrize(
    "heads",
    [
        pytest.param(set(), id="label-not-yet-in-the-search-index"),
        pytest.param(GitHubError("HTTP 502"), id="heads-unknown"),
        pytest.param({"shared"}, id="head-already-in-the-label-search"),
    ],
)
def test_run_reconcile_revokes_a_fork_success_in_the_run_that_releases_to_project_ci(
    mock_project_ci_heads, client, tmp_path, heads
):
    if isinstance(heads, Exception):
        mock_project_ci_heads.side_effect = heads
    else:
        mock_project_ci_heads.return_value = heads
    revoke = ("pending", f"https://github.com/{REPO}/pull/1/checks", CI_PASSED_WAITING_PROJECT_CI_DESCRIPTION)

    _run_reconcile_with_green_pull_requests(client, tmp_path, 1, state=ForkState.RELEASED, ci_passed=revoke)

    posted_calls = [
        c for c in client.set_status.call_args_list if c.kwargs.get("context") == CI_PASSED_CONTEXT
    ]
    assert posted_calls == [mock.call(1, "shared", *revoke, context=CI_PASSED_CONTEXT)]


@pytest.mark.parametrize(
    "live",
    [
        pytest.param(
            {"head": {"sha": "shared"}, "labels": [{"name": "use project ci"}]}, id="labelled-since"
        ),
        pytest.param({"head": {"sha": "newer"}, "labels": []}, id="head-changed"),
    ],
)
def test_run_reconcile_reads_the_pull_request_live_before_posting_a_fork_success(client, tmp_path, live):
    _run_reconcile_with_green_pull_requests(client, tmp_path, 1, live=live)

    client.set_status.assert_not_called()
    client.rest_get.assert_any_call(f"repos/{REPO}/pulls/1")


def test_run_reconcile_reads_the_pull_requests_of_the_head_branch_before_posting_a_fork_success(
    client, tmp_path
):
    other = {"head": {"sha": "shared"}, "labels": [{"name": "use project ci"}]}

    _run_reconcile_with_green_pull_requests(client, tmp_path, 1, same_branch=[other])

    client.set_status.assert_not_called()
    assert any(
        "/pulls?state=open" in c.args[0] and "head=" in c.args[0] for c in client.rest_get.call_args_list
    )


def test_run_reconcile_still_revokes_when_the_labelled_heads_are_unknown(
    mock_project_ci_heads, client, tmp_path
):
    mock_project_ci_heads.side_effect = GitHubError("HTTP 502")
    pending = ("pending", RUN_URL, "Fork CI result no longer trusted")

    _run_reconcile_with_green_pull_requests(client, tmp_path, 1, ci_passed=pending)

    client.set_status.assert_called_once_with(1, "shared", *pending, context=CI_PASSED_CONTEXT)


def test_report_project_ci_passed_revokes_a_pull_request_the_heads_search_missed(
    mock_project_ci_heads, mock_report_project_ci_passed, client, tmp_path
):
    # The heads list was empty at the start of the run, as when the search lags behind a new label.
    mock_project_ci_heads.return_value = set()
    mock_report_project_ci_passed.side_effect = report_project_ci_passed
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(),
        _search_result(_passed_node(state="SUCCESS", description=FORK_CI_PASSED_DESCRIPTION)),
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    with mock.patch("airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started", autospec=True):
        run_reconcile(
            client,
            CONFIG,
            now=NOW,
            run_url="https://run",
            output_file=tmp_path / "s.json",
            workflows_dir=tmp_path,
        )

    client.set_status.assert_called_once_with(1, "sha1", *WAITING, context=CI_PASSED_CONTEXT)


def test_run_reconcile_still_revokes_a_fork_success_on_a_labelled_head(
    mock_project_ci_heads, client, tmp_path
):
    mock_project_ci_heads.return_value = {"shared"}
    revoke = ("pending", RUN_URL, "Fork CI result no longer trusted")

    _run_reconcile_with_green_pull_requests(client, tmp_path, 1, ci_passed=revoke)

    client.set_status.assert_called_once_with(1, "shared", *revoke, context=CI_PASSED_CONTEXT)


@pytest.mark.parametrize("workflow_file", ["ci-amd.yml", "ci.yml", "ci-amd-arm.yml"])
def test_find_project_ci_passed_url_accepts_the_workflow_files_of_release_branches(workflow_file):
    node = _passed_node(
        suites=[_passed_suite(5, path=f".github/workflows/{workflow_file}")], state="SUCCESS", description="x"
    )

    assert find_project_ci_passed_url(node) == PROJECT_PASSED_URL


def test_read_project_ci_passed_url_accepts_the_workflow_files_of_release_branches(client):
    run = {**_run_json(5, "ci.yml"), "check_suite_id": 7}
    client.rest_get.side_effect = _rest_for_project_ci_passed([run], [("CI passed", "success", 7)])

    assert read_project_ci_passed_url(client, REPO, "sha1") == PROJECT_PASSED_URL


def test_run_reconcile_reports_project_ci_passed_after_the_loop(
    mock_project_ci_heads, mock_report_project_ci_passed, client, tmp_path
):
    order = mock.Mock()
    order.attach_mock(client.set_status, "set_status")
    order.attach_mock(mock_report_project_ci_passed, "report")
    mock_project_ci_heads.return_value = {"other"}

    _run_reconcile_with_green_pull_requests(client, tmp_path, 1)

    names = [c[0] for c in order.mock_calls]
    assert names.index("report") > names.index("set_status")
    assert mock_report_project_ci_passed.call_args.kwargs["budget"] == MAX_PROJECT_CI_PASSED_PER_RUN


def test_run_reconcile_reports_project_ci_passed_failure(mock_report_project_ci_passed, client, tmp_path):
    client.graphql.side_effect = [_search_result(), _search_result(), _search_result()]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    mock_report_project_ci_passed.side_effect = GitHubError("gh api failed: HTTP 502")

    with mock.patch(
        "airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started", autospec=True
    ) as mock_started:
        mock_started.return_value = []
        has_alerts = run_reconcile(
            client,
            CONFIG,
            now=NOW,
            run_url="https://run",
            output_file=tmp_path / "s.json",
            workflows_dir=tmp_path,
        )

    assert has_alerts is True
    assert (
        "reporting `CI passed` for `use project ci` failed: GitHubError: HTTP 502"
        in (tmp_path / "s.json").read_text()
    )


def test_report_project_ci_passed_counts_only_the_successes_that_were_written(client):
    client.graphql.return_value = _search_result(
        *(_passed_node(n, state="PENDING", description="x", suites=[_passed_suite(5)]) for n in (1, 2, 3))
    )
    client.set_status.side_effect = [GitHubError("HTTP 502"), None, None]

    assert report_project_ci_passed(client, repo=REPO, attention=[], budget=1) == [2]


def test_find_failed_jobs_lists_finished_jobs_that_did_not_pass():
    jobs = [
        _fork_job("Static checks"),
        _fork_job("Postgres tests", conclusion="failure"),
        _fork_job("Helm tests", status="in_progress", conclusion=None),
        _fork_job("Docs", conclusion="timed_out"),
        _fork_job("Java SDK tests", conclusion="skipped"),
        _fork_job("Platform: AMD", conclusion="failure"),
        _fork_job("Postgres tests", conclusion="cancelled", url="https://job/second"),
        _fork_job("MySQL tests", conclusion="cancelled", url="https://job/cancelled"),
        _fork_job("MySQL tests", conclusion="failure"),
    ]

    assert find_failed_jobs(jobs) == [
        FailedJob("MySQL tests", "https://job/MySQL tests", "failure"),
        FailedJob("Postgres tests", "https://job/Postgres tests", "failure"),
        FailedJob("Docs", "https://job/Docs", "timed_out"),
    ]


@pytest.mark.parametrize(
    ("read_jobs", "side_effect", "expected", "reads"),
    [
        pytest.param({1: [_fork_job("A", conclusion="failure")]}, None, ["A"], False, id="read-this-run"),
        pytest.param({}, [[_fork_job("B", conclusion="failure")]], ["B"], True, id="not-read-yet"),
        pytest.param({}, GitHubError("HTTP 502"), None, True, id="unreadable"),
        pytest.param({1: None}, None, None, False, id="read-failed-this-run"),
    ],
)
def test_read_failed_jobs(client, read_jobs, side_effect, expected, reads):
    client.get_run_jobs.side_effect = side_effect

    failed = read_failed_jobs(client, _pr(), COMPLETED_RUN, read_jobs)

    assert (None if failed is None else [job.name for job in failed]) == expected
    assert client.get_run_jobs.called is reads
    assert 1 in read_jobs


def test_a_failed_jobs_read_is_not_repeated_for_the_state_comment(client):
    client.rest_get.return_value = []
    client.get_run_jobs.side_effect = GitHubError("HTTP 502")
    read_jobs: dict = {}
    reporter = JobStatusReporter(client, repo=REPO, budget=10, read_jobs=read_jobs)

    with pytest.raises(GitHubError):
        reporter.report(_pr(), COMPLETED_RUN)

    assert read_failed_jobs(client, _pr(), COMPLETED_RUN, read_jobs) is None
    client.get_run_jobs.assert_called_once_with("someone/airflow", 1)


def test_job_status_reporter_keeps_the_jobs_it_read(client):
    jobs = [_fork_job("Static checks", conclusion="failure")]
    reporter = JobStatusReporter(_reporter_client(client, jobs), repo=REPO, budget=10)

    reporter.report(_pr(), COMPLETED_RUN)

    assert reporter.read_jobs == {1: jobs}


FAILED_JOB = FailedJob("Static checks", "https://job/1", "failure")
FORK_ACTIONS_URL = "https://github.com/someone/airflow/actions/workflows/ci-amd.yml"
READY = ("fork ci required", "ready for maintainer review")
FORK_SUCCESS = {"ci_passed_state": "success", "ci_passed_description": FORK_CI_PASSED_DESCRIPTION}


@pytest.mark.parametrize(
    ("marker", "fork", "pr_overrides", "status_before", "expected_status", "expected_ci_passed"),
    [
        pytest.param(
            _marker("setup_required", gate_checked=True),
            ForkObservation(workflow_state="disabled_fork"),
            {},
            ("error", FORK_ACTIONS_URL, "Fork CI not set up - see the pull request comment"),
            ("error", FORK_ACTIONS_URL, "Author's turn: enable CI in your fork"),
            None,
            id="setup_required",
        ),
        pytest.param(
            _marker("awaiting_push", gate_checked=True),
            ForkObservation(workflow_state="active"),
            {},
            (
                "pending",
                FORK_ACTIONS_URL,
                "Fork CI enabled, waiting for a push - see the pull request comment",
            ),
            ("pending", FORK_ACTIONS_URL, "Author's turn: push a new commit"),
            None,
            id="awaiting_push",
        ),
        pytest.param(
            _marker("running", gate_checked=True),
            ForkObservation(suite_status="IN_PROGRESS", run_url=RUN_URL),
            {"is_draft": False},
            ("pending", RUN_URL, "Fork CI running - see Details (40 jobs passed)"),
            ("pending", RUN_URL, "No action needed: CI is running in the fork (40 jobs passed)"),
            None,
            id="running",
        ),
        pytest.param(
            dataclasses.replace(_marker("failed", gate_checked=True), failed_run="1:1"),
            COMPLETED_RUN,
            {"is_draft": False},
            ("failure", RUN_URL, "Fork CI failed - see Details (97 jobs passed, 31 cancelled)"),
            ("failure", RUN_URL, "Author's turn: fix the failed jobs (97 jobs passed, 31 cancelled)"),
            None,
            id="failed",
        ),
        pytest.param(
            dataclasses.replace(_marker("green", gate_checked=True), base=CURRENT_BASE),
            GREEN,
            {"is_draft": False, "labels": READY, **FORK_SUCCESS},
            ("success", RUN_URL, "Fork CI passed - see Details (130 jobs passed)"),
            ("success", RUN_URL, "Maintainers' turn: review (130 jobs passed)"),
            None,
            id="green",
        ),
        pytest.param(
            dataclasses.replace(_marker("green", gate_checked=True), base=CURRENT_BASE),
            GREEN,
            {"last_draft_actor": "someone", **FORK_SUCCESS},
            ("success", RUN_URL, "Fork CI passed - see Details (130 jobs passed)"),
            ("success", RUN_URL, "Author's turn: mark it ready for review (130 jobs passed)"),
            None,
            id="green-author-draft",
        ),
        pytest.param(
            dataclasses.replace(_marker("green", gate_checked=True), base=OVERLAPPING_BASE),
            GREEN,
            {
                "is_draft": False,
                "labels": READY,
                "ci_passed_state": "pending",
                "ci_passed_description": "Rebase on main and push: main changed 1 of the same files since",
            },
            ("success", RUN_URL, "Fork CI passed - see Details (130 jobs passed)"),
            ("success", RUN_URL, "Author's turn: rebase and push (130 jobs passed)"),
            REBASE_NEEDED,
            id="green-old-base",
        ),
    ],
)
def test_a_pull_request_showing_the_texts_from_before_the_turns_converges_in_one_run(
    client, marker, fork, pr_overrides, status_before, expected_status, expected_ci_passed
):
    pr = _pr(
        marker=marker,
        marker_comment_id=7,
        marker_comment_body=f"{render_marker(marker)}\n\n**Fork CI: {marker.state}.** Text from before.",
        current_status=status_before,
        **pr_overrides,
    )
    calls: list[str] = []
    plan = classify(
        pr,
        fork,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=_record_calls(calls, "changes_ci_files", False),
        compare_base=lambda: pytest.fail("the base was compared again"),
        find_failed_jobs=lambda: [FAILED_JOB],
    )
    apply_plan(client, pr, plan)

    assert plan.state.value == marker.state
    assert plan.status == expected_status
    assert calls == ["changes_ci_files"]
    assert parse_marker(plan.marker_comment) == dataclasses.replace(marker, changes_ci=False)
    assert plan.ci_passed == expected_ci_passed
    assert (plan.new_comments, plan.close, plan.draft) == ([], False, None)
    assert (plan.add_labels, plan.remove_labels) == ([], [])
    client.update_comment.assert_called_once_with(42, 7, plan.marker_comment)
    client.create_comment.assert_not_called()


@pytest.mark.parametrize(
    ("fork", "failed_jobs", "called", "listed"),
    [
        pytest.param(COMPLETED_RUN, [FAILED_JOB], True, True, id="failed"),
        pytest.param(
            dataclasses.replace(COMPLETED_RUN, suite_conclusion="STARTUP_FAILURE"),
            [FAILED_JOB],
            False,
            False,
            id="startup-failure",
        ),
        pytest.param(RUNNING_RUN, [FAILED_JOB], False, False, id="running"),
    ],
)
def test_state_comment_lists_the_jobs_of_a_failed_run(fork, failed_jobs, called, listed):
    find_failed = mock.Mock(return_value=failed_jobs)

    plan = classify(
        _pr(),
        fork,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        find_failed_jobs=find_failed,
    )

    assert find_failed.called is called
    assert ("- [`Static checks`](https://job/1): failed" in plan.marker_comment) is listed


@pytest.mark.parametrize(
    ("marker", "kept"),
    [
        pytest.param(_marker("failed"), True, id="failed-this-head"),
        pytest.param(_marker("failed", sha="older"), False, id="failed-earlier-head"),
        pytest.param(_marker("running"), False, id="running"),
        pytest.param(None, False, id="no-comment"),
    ],
)
def test_state_comment_is_left_for_the_next_run_only_when_it_shows_the_head_failed(marker, kept):
    plan = classify(
        _pr(is_draft=False, labels=("fork ci required", "ready for maintainer review"), marker=marker),
        COMPLETED_RUN,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        find_failed_jobs=lambda: None,
    )

    assert plan.state == ForkState.FAILED
    assert plan.status == ("failure", RUN_URL, "Author's turn: fix the failed jobs")
    assert plan.remove_labels == ["ready for maintainer review"]
    if kept:
        assert plan.marker_comment is None
    else:
        assert parse_marker(plan.marker_comment).state == "failed"
        assert parse_marker(plan.marker_comment).failed_run is None
        assert "Jobs that did not pass" not in plan.marker_comment


LISTED_FAILED_MARKER = dataclasses.replace(_marker("failed"), failed_run="1:1")


FIX_THE_FAILED_JOBS = "**Author's turn: fix the failed jobs**"
CANCELLED = dataclasses.replace(COMPLETED_RUN, suite_conclusion="CANCELLED")
CANCELLED_JOB = FailedJob("Tests", "https://job/2", "cancelled")


@pytest.mark.parametrize(
    ("marker", "fork", "find_failed", "headline"),
    [
        pytest.param(_marker("running"), COMPLETED_RUN, None, FIX_THE_FAILED_JOBS, id="running-to-failed"),
        pytest.param(_marker("green"), COMPLETED_RUN, None, FIX_THE_FAILED_JOBS, id="green-to-failed"),
        pytest.param(
            _marker("failed", sha="older"), COMPLETED_RUN, None, FIX_THE_FAILED_JOBS, id="failed-earlier-head"
        ),
        pytest.param(None, COMPLETED_RUN, None, None, id="first-state-comment"),
        pytest.param(LISTED_FAILED_MARKER, COMPLETED_RUN, None, None, id="same-failed-run"),
        pytest.param(
            LISTED_FAILED_MARKER,
            dataclasses.replace(COMPLETED_RUN, run_attempt=2),
            None,
            FIX_THE_FAILED_JOBS,
            id="re-run-failed",
        ),
        pytest.param(_marker("failed"), COMPLETED_RUN, None, None, id="jobs-listed-only-now"),
        pytest.param(
            _marker("running"),
            dataclasses.replace(COMPLETED_RUN, suite_conclusion="STARTUP_FAILURE"),
            None,
            "**Author's turn: check your fork's Actions settings**",
            id="startup-failure",
        ),
        pytest.param(_marker("running"), CANCELLED, lambda: [CANCELLED_JOB], None, id="cancelled"),
        pytest.param(
            _marker("running"),
            CANCELLED,
            lambda: [FAILED_JOB, CANCELLED_JOB],
            FIX_THE_FAILED_JOBS,
            id="cancelled-after-a-job-failed",
        ),
        pytest.param(_marker("running"), RUNNING_RUN, None, None, id="still-running"),
    ],
)
def test_a_new_failure_tells_the_author_in_a_new_comment(marker, fork, find_failed, headline):
    plan = _classify_failed(_pr(marker=marker), fork, find_failed=find_failed)

    notices = [comment for comment in plan.new_comments if "in your fork" in comment]
    assert [notice.split("\n", 1)[0] for notice in notices] == ([headline] if headline else [])
    if headline:
        assert f"[The fork run]({RUN_URL})" in notices[0]


def test_a_failed_re_run_whose_jobs_cannot_be_read_waits_with_its_notice():
    pr = _pr(marker=LISTED_FAILED_MARKER)
    re_run = dataclasses.replace(COMPLETED_RUN, run_attempt=2)

    unread = _classify_failed(pr, re_run, find_failed=lambda: None)
    read = _classify_failed(pr, re_run)

    assert (unread.new_comments, unread.marker_comment) == ([], None)
    assert len(read.new_comments) == 1
    assert parse_marker(read.marker_comment).failed_run == "1:2"


def test_a_cancelled_run_asks_to_re_run_or_push():
    plan = _classify_failed(_pr(marker=_marker("running")), CANCELLED, find_failed=lambda: [CANCELLED_JOB])

    assert plan.state == ForkState.FAILED
    assert plan.status == ("failure", RUN_URL, "Author's turn: re-run or push")
    assert "**Author's turn: re-run or push**" in plan.marker_comment
    assert "gh run rerun 1 --failed -R someone/airflow" in plan.marker_comment
    assert plan.new_comments == []


def test_a_run_cancelled_after_a_job_failed_asks_to_fix_it():
    plan = _classify_failed(
        _pr(marker=_marker("running")), CANCELLED, find_failed=lambda: [FAILED_JOB, CANCELLED_JOB]
    )

    assert plan.status == ("failure", RUN_URL, "Author's turn: fix the failed jobs")
    assert "was cancelled before it finished" not in plan.marker_comment
    assert "Static checks" in plan.marker_comment


def test_a_run_cancelled_after_a_job_timed_out_asks_to_fix_it():
    timed_out = FailedJob("Tests", "https://job/3", "timed_out")

    plan = _classify_failed(_pr(marker=_marker("running")), CANCELLED, find_failed=lambda: [timed_out])

    assert plan.status == ("failure", RUN_URL, "Author's turn: fix the failed jobs")
    assert [comment.splitlines()[0] for comment in plan.new_comments] == [FIX_THE_FAILED_JOBS]


def test_a_cancelled_run_whose_jobs_cannot_be_read_waits_to_post_its_notice():
    unread = _classify_failed(_pr(marker=_marker("running")), CANCELLED, find_failed=lambda: None)

    assert unread.marker_comment is None
    assert unread.new_comments == []

    read = _classify_failed(_pr(marker=_marker("running")), CANCELLED, find_failed=lambda: [FAILED_JOB])

    assert [comment.splitlines()[0] for comment in read.new_comments] == [FIX_THE_FAILED_JOBS]


def _classify_failed(pr, fork=COMPLETED_RUN, find_failed=None):
    return classify(
        pr,
        fork,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        find_failed_jobs=find_failed or (lambda: [FAILED_JOB]),
    )


@pytest.mark.parametrize(
    ("fork", "marker_overrides", "reads"),
    [
        pytest.param(COMPLETED_RUN, {}, False, id="unchanged"),
        pytest.param(dataclasses.replace(COMPLETED_RUN, run_attempt=2), {}, True, id="re-run"),
        pytest.param(COMPLETED_RUN, {"failed_run": None}, True, id="not-listed-yet"),
    ],
)
def test_jobs_of_a_listed_failed_run_are_not_read_again(fork, marker_overrides, reads):
    pr = _pr(is_draft=False, labels=("fork ci required",))
    listed = _classify_failed(pr).marker_comment
    marker = dataclasses.replace(parse_marker(listed), **marker_overrides)
    find_failed = mock.Mock(return_value=[FAILED_JOB])

    plan = _classify_failed(
        dataclasses.replace(pr, marker=marker, marker_comment_body=listed), fork, find_failed
    )

    assert parse_marker(listed).failed_run == "1:1"
    assert find_failed.called is reads
    if not reads:
        assert plan.marker_comment is None


def test_monitor_interval_is_the_monitor_workflow_cadence():
    workflow = yaml.safe_load(MONITOR_WORKFLOW.read_text())

    crons = [entry["cron"] for entry in workflow[True]["schedule"]]

    assert crons == [f"*/{MONITOR_INTERVAL // timedelta(minutes=1)} * * * *"]


@pytest.mark.parametrize(
    ("error", "release"),
    [
        pytest.param(None, True, id="success"),
        pytest.param("HTTP 404: Not Found", True, id="missing-run"),
        pytest.param("HTTP 410: Gone", True, id="expired-run"),
        pytest.param("HTTP 502: Bad Gateway", False, id="server-error"),
        pytest.param("HTTP 429: Too Many Requests", False, id="rate-limit"),
        pytest.param("request timed out", False, id="timeout"),
        pytest.param("rerun rejected", True, id="unknown-error"),
        pytest.param("HTTP 403: Forbidden", True, id="forbidden"),
        pytest.param("HTTP 403: secondary rate limit", False, id="secondary-rate-limit"),
        pytest.param("HTTP 422: Workflow run is older than 30 days", True, id="expired-422"),
        pytest.param("HTTP 422: Unprocessable Entity", True, id="unclassified-422"),
    ],
)
def test_apply_plan_reruns_before_removing_fork_ci_label(client, error, release):
    pr = _pr(is_draft=False, labels=("fork ci required", "use project ci"))
    plan = Plan(state=ForkState.RELEASED, remove_labels=["fork ci required"])
    calls = []

    def rerun(number, run_id):
        calls.append(("rerun", number, run_id))
        if error:
            raise GitHubError(error)

    client.rerun_run.side_effect = rerun
    client.remove_label.side_effect = lambda number, label: calls.append(("remove", number, label))

    if release:
        apply_plan(client, pr, plan, rerun_run_id=77)
        assert plan.rerun_refused is bool(error)
        assert calls == [("rerun", 42, 77), ("remove", 42, "fork ci required")]
        if error:
            assert plan.attention == ["Workflow run 77 is unavailable; project CI requires a new run"]
        else:
            assert not plan.attention
    else:
        with pytest.raises(GitHubError):
            apply_plan(client, pr, plan, rerun_run_id=77)
        assert not plan.rerun_refused
        client.remove_label.assert_not_called()
        assert calls == [("rerun", 42, 77)]


@pytest.mark.parametrize(
    ("run_attempt", "should_rerun"),
    [
        pytest.param(1, True, id="never-rerun"),
        pytest.param(2, False, id="already-rerun"),
    ],
)
def test_find_latest_gated_run_uses_head_commit_beyond_tamper_window(client, run_attempt, should_rerun):
    run = _run(77, sha="abc123", age_hours=48, minutes=1, run_attempt=run_attempt)
    finder = _finder(client, [], jobs=GATED_JOBS, compare_files=("README.md",))
    original_rest_get = client.rest_get.side_effect

    def rest_get(path, paginate=False, items_key=None):
        if "/actions/workflows/ci-amd.yml/runs?" in path:
            return {"workflow_runs": [run]}
        return original_rest_get(path, paginate=paginate, items_key=items_key)

    client.rest_get.side_effect = rest_get
    result = finder.find_latest_gated_run(_pr())
    assert (result is not None) is should_rerun
    if result is not None:
        assert result.id == 77


MONITOR_WORKFLOW = AIRFLOW_ROOT_PATH / ".github/workflows/fork-ci-monitor.yml"
GATE_WORKFLOW = AIRFLOW_ROOT_PATH / ".github/workflows/ci-amd.yml"
GATE_SCRIPT_PATH = "dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py"
# Answers `gh api` from the JSON file FAKE_GH_RESPONSES, by endpoint and the query fields of a GET,
# and records each call.
FAKE_GH = r"""
import json, os, subprocess, sys

method, endpoint, fields, jq = None, None, {}, None
args = sys.argv[2:]
while args:
    flag = args.pop(0)
    if flag == "-X":
        method = args.pop(0)
    elif flag in ("-f", "-F"):
        name, _, value = args.pop(0).partition("=")
        fields[name] = value
    elif flag == "--jq":
        jq = args.pop(0)
    else:
        endpoint = flag
with open(os.environ["FAKE_GH_CALLS"], "a") as calls:
    calls.write(json.dumps([method, endpoint, fields]) + "\n")
responses = json.load(open(os.environ["FAKE_GH_RESPONSES"]))
if endpoint == "graphql":
    endpoint = "graphql " + (fields.get("config", "").partition(":")[0] or fields.get("id", ""))
elif method in ("POST", "DELETE"):
    sys.exit("gh: Server Error (HTTP 502)" if responses.get(f"{method} {endpoint}", {}) is None else 0)
elif fields:
    endpoint += "?" + "&".join(f"{name}={value}" for name, value in sorted(fields.items()))
if endpoint not in responses:
    sys.exit(f"fake gh: no response for {endpoint}")
response = responses[endpoint]
if response is None:
    sys.exit("gh: Server Error (HTTP 502)")
output = json.dumps(response)
if jq is not None:
    jq_run = subprocess.run(["jq", "-r", "-c", jq], input=output, capture_output=True, text=True, check=True)
    output = jq_run.stdout
sys.stdout.write(output)
"""


def _run_workflow_step(tmp_path, job, step_name, env, responses, files=None, workflow=MONITOR_WORKFLOW):
    """
    Run a step of a workflow with bash, against a fake ``gh`` answering from ``responses``.

    :param env: the values of the step's ``${{ }}`` environment variables.
    :param responses: per endpoint, what ``gh api`` returns; None fails the call. A GET with query
        fields is ``<endpoint>?<name>=<value>&...``, sorted by name. A GraphQL request is
        ``graphql <base branch>`` for the gate files and ``graphql <node id>`` for a mutation. A
        ``POST <endpoint>`` or ``DELETE <endpoint>`` entry of None fails that write, which succeeds
        otherwise.
    :param files: files to create in the working directory, by path.
    :return: the finished process, and the ``gh`` calls as ``[method, endpoint, fields]``.
    """
    if shutil.which("jq") is None:
        pytest.fail("jq is not installed; the workflow steps and the fake gh run it")
    step = next(
        step
        for step in yaml.safe_load(workflow.read_text())["jobs"][job]["steps"]
        if step.get("name") == step_name
    )
    work, bin_dir, runner_temp = tmp_path / "work", tmp_path / "bin", tmp_path / "runner"
    for directory in (work, bin_dir, runner_temp):
        directory.mkdir(parents=True, exist_ok=True)
    for path, text in (files or {}).items():
        (work / path).parent.mkdir(parents=True, exist_ok=True)
        (work / path).write_text(text)
    (tmp_path / "fake_gh.py").write_text(FAKE_GH)
    (tmp_path / "responses.json").write_text(json.dumps(responses))
    for name, command in (
        ("gh", f'"{sys.executable}" "{tmp_path / "fake_gh.py"}"'),
        ("python3", f'"{sys.executable}"'),
    ):
        (bin_dir / name).write_text(
            textwrap.dedent(
                f"""\
                #!/bin/sh
                exec {command} "$@"
                """
            )
        )
        (bin_dir / name).chmod(0o755)
    process = subprocess.run(
        [shutil.which("bash"), "-eo", "pipefail", "-c", step["run"]],
        env={
            **{name: value for name, value in step.get("env", {}).items() if "${{" not in str(value)},
            **env,
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "RUNNER_TEMP": str(runner_temp),
            "GITHUB_OUTPUT": str(tmp_path / "output"),
            "GITHUB_STEP_SUMMARY": str(tmp_path / "summary"),
            "GITHUB_REPOSITORY": REPO,
            "FAKE_GH_RESPONSES": str(tmp_path / "responses.json"),
            "FAKE_GH_CALLS": str(tmp_path / "calls.jsonl"),
        },
        cwd=work,
        capture_output=True,
        text=True,
        check=False,
    )
    calls = tmp_path / "calls.jsonl"
    return process, [json.loads(line) for line in calls.read_text().splitlines()] if calls.exists() else []


EXPRESSION_TOKEN = re.compile(r"\s*('(?:[^']|'')*'|==|!=|&&|\|\||[!(),]|[\w.-]+)\s*")


def _to_string(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return str(value).lower()
    return str(value)


def _to_number(value: Any) -> float:
    if value is None or value == "":
        return 0.0
    try:
        return float(value)
    except (TypeError, ValueError):
        return math.nan


def _equals(left: Any, right: Any) -> bool:
    if isinstance(left, str) and isinstance(right, str):
        return left.casefold() == right.casefold()
    if type(left) is type(right):
        return left == right
    return _to_number(left) == _to_number(right)


def _evaluate(expression: str, context: dict[str, Any], status: str = "success") -> Any:
    """
    Evaluate a GitHub Actions expression made of the operators and functions the workflows here use.

    As in GitHub, a missing property is null, strings compare ignoring case, and values of different
    types compare as numbers.

    :param status: the job's status that ``success()``, ``failure()`` and ``cancelled()`` see.
    """
    functions: dict[str, Callable[..., Any]] = {
        "format": lambda template, *args: template.format(*map(_to_string, args)),
        "always": lambda: True,
        "success": lambda: status == "success",
        "failure": lambda: status == "failure",
        "cancelled": lambda: status == "cancelled",
    }
    tokens: list[str] = []
    expression = expression.strip()
    position = 0
    while position < len(expression):
        match = EXPRESSION_TOKEN.match(expression, position)
        if match is None:
            raise ValueError(f"Unsupported expression: {expression[position:]!r}")
        tokens.append(match[1])
        position = match.end()
    tokens.reverse()

    def peek() -> str | None:
        return tokens[-1] if tokens else None

    def parse_or() -> Any:
        value = parse_and()
        while peek() == "||":
            tokens.pop()
            right = parse_and()
            value = value or right
        return value

    def parse_and() -> Any:
        value = parse_comparison()
        while peek() == "&&":
            tokens.pop()
            right = parse_comparison()
            value = value and right
        return value

    def parse_comparison() -> Any:
        value = parse_unary()
        while peek() in ("==", "!="):
            equal = tokens.pop() == "=="
            value = _equals(value, parse_unary()) is equal
        return value

    def parse_unary() -> Any:
        if peek() == "!":
            tokens.pop()
            return not parse_unary()
        return parse_primary()

    def parse_primary() -> Any:
        token = tokens.pop()
        if token == "(":
            inner = parse_or()
            tokens.pop()
            return inner
        if token.startswith("'"):
            return token[1:-1].replace("''", "'")
        if peek() == "(":
            tokens.pop()
            arguments = []
            while peek() != ")":
                arguments.append(parse_or())
                if peek() == ",":
                    tokens.pop()
            tokens.pop()
            return functions[token](*arguments)
        if token in ("true", "false", "null"):
            return {"true": True, "false": False, "null": None}[token]
        value: Any = context
        for name in token.split("."):
            value = value.get(name) if isinstance(value, dict) else None
        return value

    value = parse_or()
    if tokens:
        raise ValueError(f"Unsupported expression: {expression!r}")
    return value


def _render(text: str, context: dict[str, Any]) -> str:
    """Replace each ``${{ }}`` of a workflow value with what it evaluates to."""
    return re.sub(
        r"\$\{\{(.*?)\}\}", lambda match: _to_string(_evaluate(match[1], context)), text, flags=re.S
    )


def _monitor_event(event_name, *, inputs=None, workflow_run=None):
    """The contexts a monitor run in apache/airflow has for this event."""
    return {
        "github": {
            "event_name": event_name,
            "repository": REPO,
            "run_id": 1234,
            "event": {"workflow_run": workflow_run},
        },
        "inputs": inputs or {},
    }


def _tests_amd_run(event="pull_request", head_repository="someone/airflow"):
    """The `workflow_run` payload of a `Tests (AMD)` run; ``head_repository`` is None for a deleted fork."""
    return {"event": event, "head_repository": head_repository and {"full_name": head_repository}}


MONITOR_EVENTS = {
    "schedule": _monitor_event("schedule"),
    "started-by-hand": _monitor_event("workflow_dispatch", inputs={"dry-run": False, "pull-requests": ""}),
    "targeted": _monitor_event("workflow_dispatch", inputs={"dry-run": False, "pull-requests": "12 34"}),
    "push-from-a-fork": _monitor_event("workflow_run", workflow_run=_tests_amd_run()),
    "push-from-a-deleted-fork": _monitor_event(
        "workflow_run", workflow_run=_tests_amd_run(head_repository=None)
    ),
    "push-from-a-branch-here": _monitor_event(
        "workflow_run", workflow_run=_tests_amd_run(head_repository=REPO)
    ),
    "push-to-main": _monitor_event("workflow_run", workflow_run=_tests_amd_run("push", head_repository=REPO)),
}
SKIPPED_RUN_NAME = "Skipped: not a push to a pull request from a fork"


@pytest.mark.parametrize(
    ("event", "started", "group", "run_name"),
    [
        pytest.param("schedule", ["reconcile"], "fork-ci-monitor", "Scheduled run", id="schedule"),
        pytest.param(
            "started-by-hand",
            ["reconcile"],
            "fork-ci-monitor",
            "Full run started by hand",
            id="started-by-hand",
        ),
        pytest.param(
            "targeted",
            ["reconcile"],
            "fork-ci-monitor",
            "Targeted run for pull requests 12 34",
            id="targeted",
        ),
        pytest.param(
            "push-from-a-fork",
            ["dispatch-for-gated-push"],
            "fork-ci-monitor-1234",
            "Dispatch job for a push from someone/airflow",
            id="push-from-a-fork",
        ),
        pytest.param(
            "push-from-a-deleted-fork", [], "fork-ci-monitor-1234", SKIPPED_RUN_NAME, id="deleted-fork"
        ),
        pytest.param(
            "push-from-a-branch-here", [], "fork-ci-monitor-1234", SKIPPED_RUN_NAME, id="branch-here"
        ),
        pytest.param("push-to-main", [], "fork-ci-monitor-1234", SKIPPED_RUN_NAME, id="push-to-main"),
    ],
)
def test_monitor_starts_the_jobs_of_each_event(event, started, group, run_name):
    workflow = yaml.safe_load(MONITOR_WORKFLOW.read_text())
    context = MONITOR_EVENTS[event]

    jobs = [
        name for name, job in workflow["jobs"].items() if "needs" not in job and _evaluate(job["if"], context)
    ]

    assert jobs == started
    assert _render(workflow["concurrency"]["group"], context) == group
    assert _render(workflow["run-name"], context) == run_name


@pytest.mark.parametrize(
    ("event", "draft_changes", "runs"),
    [
        pytest.param("targeted", "[]", False, id="targeted-without-changes"),
        pytest.param("targeted", '[{"number": 1}]', True, id="targeted-with-changes"),
        pytest.param("schedule", "[]", True, id="scheduled-without-changes"),
        pytest.param("schedule", "", False, id="reconcile-failed-before-the-list"),
    ],
)
def test_draft_state_job_runs_for_draft_changes_and_for_every_scheduled_run(event, draft_changes, runs):
    draft_state = yaml.safe_load(MONITOR_WORKFLOW.read_text())["jobs"]["draft-state"]
    context = {**MONITOR_EVENTS[event], "needs": {"reconcile": {"outputs": {"draft-changes": draft_changes}}}}

    assert bool(_evaluate(draft_state["if"], context)) is runs


PUSH_SHA = "a" * 40
PUSH_PULL_REQUESTS = f"repos/{REPO}/pulls?head=someone:my-change&per_page=100&state=open"
MONITOR_RUNS = f"repos/{REPO}/actions/workflows/fork-ci-monitor.yml/runs"
MONITOR_DISPATCHES = f"repos/{REPO}/actions/workflows/fork-ci-monitor.yml/dispatches"
GATE_ON = textwrap.dedent(
    """\
    enabled = true
    enabled_since = 2026-10-01T00:00:00Z
    """
)
GATE_OFF = "enabled = false\n"


def _gate_files(config: str | None, script: bool = True) -> dict:
    return {
        "data": {
            "repository": {
                "config": None if config is None else {"text": config},
                "script": {"id": "B_1"} if script else None,
            }
        }
    }


def _push_pull_request(number, base="main", association="CONTRIBUTOR", head_sha=PUSH_SHA):
    return {
        "number": number,
        "user": {"login": "someone"},
        "author_association": association,
        "created_at": "2026-11-01T00:00:00Z",
        "head": {"sha": head_sha},
        "base": {"ref": base},
    }


def _dispatch_for_push(tmp_path, pulls, gate_files, monitor_runs=(), gate_script=None, responses=None):
    """
    Run the dispatch job's step for a push of ``PUSH_SHA`` to someone/airflow's branch.

    :param gate_files: per base branch, what the gate files query returns; None fails the query.
    :param gate_script: the gate script main has; ``fork_ci_gate.py`` by default.
    :param monitor_runs: the monitor's runs, each listed for a query of its event.
    :param responses: answers of ``gh api`` that replace the default ones, by endpoint.
    :return: the finished step, and the pull requests it started a targeted run for, or None.
    """
    script = gate_script or (AIRFLOW_ROOT_PATH / GATE_SCRIPT_PATH).read_text()
    process, calls = _run_workflow_step(
        tmp_path,
        "dispatch-for-gated-push",
        "Start a targeted run for the gated pull requests",
        env={
            "GH_TOKEN": "token",
            "REPO": REPO,
            "HEAD_REPOSITORY": "someone/airflow",
            "HEAD_BRANCH": "my-change",
            "HEAD_SHA": PUSH_SHA,
            "CI_RUN_ID": "77",
        },
        responses={
            PUSH_PULL_REQUESTS: list(pulls),
            **{f"repos/{REPO}/pulls/{pull['number']}": {"labels": []} for pull in pulls},
            **{f"graphql {base}": files for base, files in gate_files.items()},
            **{
                f"{MONITOR_RUNS}?event={event}&per_page=10": {
                    "workflow_runs": [run for run in monitor_runs if run["event"] == event]
                }
                for event in ("schedule", "workflow_dispatch", "workflow_run")
            },
            **(responses or {}),
        },
        files={GATE_SCRIPT_PATH: script},
    )
    dispatches = [
        fields for method, endpoint, fields in calls if (method, endpoint) == ("POST", MONITOR_DISPATCHES)
    ]
    assert len(dispatches) <= 1
    assert all(fields["ref"] == "main" for fields in dispatches)
    return process, dispatches[0]["inputs[pull-requests]"] if dispatches else None


def test_dispatch_job_starts_a_targeted_run_for_the_gated_pull_requests_of_the_push(tmp_path):
    pulls = [
        _push_pull_request(1),
        _push_pull_request(2, association="MEMBER"),
        _push_pull_request(3),
        _push_pull_request(4, head_sha="b" * 40),
    ]

    process, dispatched = _dispatch_for_push(tmp_path, pulls, {"main": _gate_files(GATE_ON)})

    assert process.returncode == 0, process.stderr
    assert dispatched == "1 3"


@pytest.mark.parametrize(
    ("gate_files", "dispatched"),
    [
        pytest.param(
            {"main": _gate_files(GATE_OFF), "v3-1-test": _gate_files(GATE_ON)}, "1", id="gated-base"
        ),
        pytest.param({"main": _gate_files(GATE_ON), "v3-1-test": _gate_files(GATE_OFF)}, None, id="gate-off"),
        pytest.param(
            {"main": _gate_files(GATE_ON), "v3-1-test": _gate_files(None, script=False)},
            None,
            id="base-without-the-gate",
        ),
    ],
)
def test_dispatch_job_decides_with_the_gate_configuration_of_the_base_branch(
    tmp_path, gate_files, dispatched
):
    process, started = _dispatch_for_push(tmp_path, [_push_pull_request(1, base="v3-1-test")], gate_files)

    assert process.returncode == 0, process.stderr
    assert started == dispatched


def _decide_in_the_gate_job(tmp_path, *, config, script):
    """
    Run the gate step of ci-amd.yml for an external contributor's pull request.

    :param config: whether the base branch has the gate configuration.
    :param script: whether the base branch has the gate script.
    :return: "fork CI" or "project CI", or "undecided" when the step fails.
    """
    files = {".github/fork-ci-gate.toml": GATE_ON} if config else {}
    if script:
        files[GATE_SCRIPT_PATH] = (AIRFLOW_ROOT_PATH / GATE_SCRIPT_PATH).read_text()
    process, _ = _run_workflow_step(
        tmp_path,
        "gate",
        "Decide whether project CI runs",
        env={
            "GITHUB_EVENT_NAME": "pull_request",
            "PR_NUMBER": "1",
            "PR_HEAD_REPO": "someone/airflow",
            "PR_AUTHOR": "someone",
            "PR_AUTHOR_ASSOCIATION": "CONTRIBUTOR",
            "PR_CREATED_AT": "2026-11-01T00:00:00Z",
        },
        responses={f"repos/{REPO}/pulls/1": {"labels": []}},
        files=files,
        workflow=GATE_WORKFLOW,
    )
    if process.returncode:
        return "undecided"
    return "fork CI" if "project-ci=false" in (tmp_path / "output").read_text().splitlines() else "project CI"


def _decide_in_the_dispatch_job(tmp_path, *, config, script):
    """``_decide_in_the_gate_job`` for the same pull request in the dispatch job, where "undecided" warns."""
    process, started = _dispatch_for_push(
        tmp_path, [_push_pull_request(1)], {"main": _gate_files(GATE_ON if config else None, script=script)}
    )
    assert process.returncode == 0, process.stderr
    if "::warning::#1:" in process.stdout:
        return "undecided"
    return "project CI" if started is None else "fork CI"


@pytest.mark.parametrize(
    ("config", "script", "decision"),
    [
        pytest.param(False, False, "project CI", id="neither"),
        pytest.param(True, False, "undecided", id="only-the-configuration"),
        pytest.param(False, True, "undecided", id="only-the-script"),
        pytest.param(True, True, "fork CI", id="both"),
    ],
)
def test_dispatch_job_decides_as_the_gate_job_whichever_gate_files_the_base_branch_has(
    tmp_path, config, script, decision
):
    gate_job = _decide_in_the_gate_job(tmp_path / "gate-job", config=config, script=script)
    dispatch_job = _decide_in_the_dispatch_job(tmp_path / "dispatch-job", config=config, script=script)

    assert (gate_job, dispatch_job) == (decision, decision)


@pytest.mark.parametrize(
    ("gate_files", "responses"),
    [
        pytest.param(_gate_files(GATE_ON, script=False), {}, id="one-gate-file"),
        pytest.param(None, {}, id="gate-files-unreadable"),
        pytest.param(_gate_files(GATE_ON), {f"repos/{REPO}/pulls/1": None}, id="labels-unreadable"),
    ],
)
def test_dispatch_job_still_starts_the_others_when_one_pull_request_cannot_be_decided(
    tmp_path, gate_files, responses
):
    pulls = [_push_pull_request(1, base="v3-1-test"), _push_pull_request(2)]

    process, started = _dispatch_for_push(
        tmp_path, pulls, {"main": _gate_files(GATE_ON), "v3-1-test": gate_files}, responses=responses
    )

    assert process.returncode == 0, process.stderr
    assert started == "2"
    assert "::warning::#1:" in process.stdout


def test_dispatch_job_reads_the_decision_from_the_outputs_the_gate_job_sets(tmp_path):
    gate_script = textwrap.dedent(
        r"""
        import os
        with open(os.environ["GITHUB_OUTPUT"], "a") as f:
            f.write("project-ci=false\nreason=external\n")
        """
    )

    process, started = _dispatch_for_push(
        tmp_path, [_push_pull_request(1)], {"main": _gate_files(GATE_ON)}, gate_script=gate_script
    )

    assert process.returncode == 0, process.stderr
    assert started == "1"


@pytest.mark.parametrize(
    ("status", "dispatched"),
    [
        *(pytest.param(status, None, id=status) for status in sorted(NOT_STARTED_RUN_STATUSES)),
        pytest.param("in_progress", "1", id="in_progress"),
        pytest.param("completed", "1", id="completed"),
    ],
)
def test_dispatch_job_leaves_the_push_to_a_scheduled_run_that_has_not_started(tmp_path, status, dispatched):
    process, started = _dispatch_for_push(
        tmp_path,
        [_push_pull_request(1)],
        {"main": _gate_files(GATE_ON)},
        monitor_runs=[{"id": 5, "status": status, "event": "schedule"}],
    )

    assert process.returncode == 0, process.stderr
    assert started == dispatched


@pytest.mark.parametrize(
    ("failing", "returncode", "dispatched"),
    [
        pytest.param(PUSH_PULL_REQUESTS, 0, None, id="listing-the-pull-requests"),
        pytest.param(f"{MONITOR_RUNS}?event=schedule&per_page=10", 0, None, id="listing-the-scheduled-runs"),
        pytest.param(
            f"{MONITOR_RUNS}?event=workflow_dispatch&per_page=10", 0, None, id="listing-the-dispatched-runs"
        ),
        pytest.param(f"POST {MONITOR_DISPATCHES}", 1, "1", id="dispatching"),
    ],
)
def test_dispatch_job_leaves_a_push_it_cannot_read_to_the_scheduled_runs_but_fails_a_failed_dispatch(
    tmp_path, failing, returncode, dispatched
):
    process, started = _dispatch_for_push(
        tmp_path, [_push_pull_request(1)], {"main": _gate_files(GATE_ON)}, responses={failing: None}
    )

    assert process.returncode == returncode
    assert started == dispatched
    assert ("::warning::Could not list" in process.stdout) is (returncode == 0)


@pytest.mark.parametrize(
    ("event", "status", "number", "dispatched"),
    [
        pytest.param("targeted", "pending", 1, "1 12 34", id="targeted-run-waiting"),
        pytest.param("targeted", "queued", 34, "12 34", id="targeted-run-for-the-same-pull-request"),
        pytest.param("targeted", "in_progress", 1, "1", id="targeted-run-in-progress"),
        pytest.param("started-by-hand", "pending", 1, None, id="full-run-waiting"),
        pytest.param("started-by-hand", "in_progress", 1, "1", id="full-run-in-progress"),
    ],
)
def test_dispatch_job_takes_over_the_pull_requests_of_a_targeted_run_that_has_not_started(
    tmp_path, event, status, number, dispatched
):
    run_name = _render(yaml.safe_load(MONITOR_WORKFLOW.read_text())["run-name"], MONITOR_EVENTS[event])

    process, started = _dispatch_for_push(
        tmp_path,
        [_push_pull_request(number)],
        {"main": _gate_files(GATE_ON)},
        monitor_runs=[{"id": 5, "status": status, "event": "workflow_dispatch", "display_title": run_name}],
    )

    assert process.returncode == 0, process.stderr
    assert started == dispatched


def test_dispatch_job_is_not_held_by_dispatch_job_runs_waiting_for_a_runner(tmp_path):
    process, started = _dispatch_for_push(
        tmp_path,
        [_push_pull_request(1)],
        {"main": _gate_files(GATE_ON)},
        monitor_runs=[{"id": 5, "status": "queued", "event": "workflow_run"}],
    )

    assert process.returncode == 0, process.stderr
    assert started == "1"


@pytest.mark.parametrize(
    "pulls",
    [
        pytest.param([], id="no-open-pull-request"),
        pytest.param([_push_pull_request(1, head_sha="b" * 40)], id="head-moved-on"),
    ],
)
def test_dispatch_job_does_nothing_for_a_push_without_an_open_pull_request_at_its_commit(tmp_path, pulls):
    process, started = _dispatch_for_push(tmp_path, pulls, {})

    assert process.returncode == 0, process.stderr
    assert started is None


def test_monitor_reacts_to_the_runs_of_the_workflow_with_the_gate_job():
    monitor = yaml.safe_load(MONITOR_WORKFLOW.read_text())
    gate = yaml.safe_load(GATE_WORKFLOW.read_text())

    assert monitor[True]["workflow_run"]["workflows"] == [gate["name"]]


def _change_draft_state(tmp_path, *, pull_requests, recorded):
    """
    Run the draft-state job's step for a draft change of #5 that GitHub refuses.

    :param recorded: the failed changes the scheduled runs recorded, None when there is no record.
    :return: whether the step asks for a Slack post.
    """
    if recorded is not None:
        (tmp_path / "runner" / "fork-ci-draft-state").mkdir(parents=True)
        (tmp_path / "runner" / "fork-ci-draft-state" / "failed.txt").write_text(recorded)
    process, _ = _run_workflow_step(
        tmp_path,
        "draft-state",
        "Change the draft state",
        env={
            "GH_TOKEN": "token",
            "REPO": REPO,
            "DRAFT_CHANGES": json.dumps([{"number": 5, "node_id": "PR_5", "draft": True, "release": False}]),
            "PULL_REQUESTS": pull_requests,
        },
        responses={"graphql PR_5": None},
    )
    assert process.returncode == 0, process.stderr
    return "new-failures=true" in (tmp_path / "output").read_text().splitlines()


@pytest.mark.parametrize(
    ("pull_requests", "recorded", "posts"),
    [
        pytest.param("5", "5\n9\n", False, id="targeted-recorded"),
        pytest.param("5", "9\n", True, id="targeted-new"),
        pytest.param("5", None, True, id="targeted-no-record"),
        pytest.param("", "5\n9\n", True, id="scheduled-changed"),
        pytest.param("", "5\n", False, id="scheduled-unchanged"),
    ],
)
def test_draft_state_job_posts_failures_the_record_does_not_hold(tmp_path, pull_requests, recorded, posts):
    assert _change_draft_state(tmp_path, pull_requests=pull_requests, recorded=recorded) is posts


@pytest.mark.parametrize(
    ("event", "writers"),
    [
        pytest.param(
            "schedule",
            {
                "Record what this run reported",
                "Clear the reported failure",
                "Record the reported failure",
                "Save what was reported",
                "Record the failed changes",
                "Save the failed changes",
            },
            id="scheduled",
        ),
        pytest.param(
            "targeted",
            {
                "Record what this run reported",
                "Clear the reported failure",
                "Record the reported failure",
                "Save what was reported",
            },
            id="targeted",
        ),
    ],
)
def test_targeted_runs_leave_the_record_of_failed_draft_changes_to_the_scheduled_runs(event, writers):
    jobs = yaml.safe_load(MONITOR_WORKFLOW.read_text())["jobs"]
    outcomes = {
        step["id"]: {"outcome": "success"} for job in jobs.values() for step in job["steps"] if "id" in step
    }
    context = {**MONITOR_EVENTS[event], "steps": outcomes}

    running = {
        step["name"]
        for job in ("reconcile", "draft-state")
        for step in jobs[job]["steps"]
        if (
            step.get("uses", "").startswith("actions/cache/save@")
            or step["name"].startswith(("Record ", "Clear "))
        )
        and any(_evaluate(step["if"], context, status) for status in ("success", "failure"))
    }

    assert running == writers


def _end_monitor_run(tmp_path, event, outcome):
    """
    Run the reconcile job's steps that follow a run's outcome, with the cache every run shares in ``tmp_path``.

    :return: for a failed run, whether its failure is posted to Slack.
    """
    reconcile = yaml.safe_load(MONITOR_WORKFLOW.read_text())["jobs"]["reconcile"]
    env = {"FAILURE_MARKER": _render(reconcile["env"]["FAILURE_MARKER"], MONITOR_EVENTS[event])}
    if outcome == "success":
        _run_workflow_step(tmp_path, "reconcile", "Clear the reported failure", env, {})
        return None
    (tmp_path / "output").unlink(missing_ok=True)
    _run_workflow_step(
        tmp_path, "reconcile", "Check whether the previous run's failure was reported", env, {}
    )
    posted = "reported=false" in (tmp_path / "output").read_text().splitlines()
    if posted:
        _run_workflow_step(tmp_path, "reconcile", "Record the reported failure", env, {})
    return posted


def test_monitor_posts_the_first_of_consecutive_failed_runs_of_each_kind(tmp_path):
    history = [
        ("targeted", "failure"),
        ("targeted", "failure"),
        ("schedule", "failure"),
        ("targeted", "success"),
        ("targeted", "failure"),
        ("schedule", "failure"),
    ]

    posted = [_end_monitor_run(tmp_path, event, outcome) for event, outcome in history]

    assert posted == [True, False, True, None, True, False]


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_compares_the_merge_the_fork_run_tested(mock_classify, mock_reporter, client, tmp_path):
    mock_classify.return_value = Plan(state=ForkState.RUNNING)
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []

    _reconcile_with_reporter(client, tmp_path)

    compare_base = mock_classify.call_args.kwargs["compare_base"]
    assert compare_base.keywords["find_tested_merge"].func is read_tested_merge


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(
            GitHubError("gh api graphql -f query=query { long } failed: HTTP 502: Bad Gateway\nmore"),
            "GitHubError: HTTP 502: Bad Gateway",
            id="gh-arguments-left-out",
        ),
        pytest.param(
            GitHubError("GraphQL errors: [x]"), "GitHubError: GraphQL errors: [x]", id="other-message"
        ),
        pytest.param(
            GitHubError(
                "gh api repos/apache/airflow/commits/"
                + "a" * 40
                + "/check-runs?check_name=CI+passed&per_page=100"
                " --paginate still failing after 4 attempts: HTTP 502: Bad Gateway"
            ),
            "GitHubError: still failing after 4 attempts: HTTP 502: Bad Gateway",
            id="retries-exhausted",
        ),
        pytest.param(
            GitHubError("gh api graphql -f query=q still rate limited after 3 attempts"),
            "GitHubError: still rate limited after 3 attempts",
            id="rate-limited",
        ),
        pytest.param(
            GitHubError("gh api repos/apache/airflow/pulls/1 timed out after 60s"),
            "GitHubError: timed out after 60s",
            id="timed-out",
        ),
        pytest.param(KeyError("sha"), "KeyError: 'sha'", id="other-exception"),
        pytest.param(RuntimeError(), "RuntimeError", id="no-message"),
        pytest.param(GitHubError("x" * 300), "GitHubError: " + "x" * 186 + "…", id="shortened"),
    ],
)
def test_describe_error(error, expected):
    assert describe_error(error) == expected


@pytest.mark.parametrize("closed_at", [None, "2099-01-01T00:00:00Z"])
def test_find_latest_gated_run_rejects_ambiguous_pull_request(client, closed_at):
    pr = _pr()
    finder = _finder(client, [], jobs=GATED_JOBS, compare_files=("README.md",))
    original_rest_get = client.rest_get.side_effect

    def rest_get(path, *args, **kwargs):
        if "/pulls?head=" in path and "state=all" in path:
            return [{"number": pr.number + 1, "closed_at": closed_at}]
        if "/actions/workflows/ci-amd.yml/runs?" in path:
            pytest.fail("Ambiguous pull request must not select a workflow")
        return original_rest_get(path, *args, **kwargs)

    client.rest_get.side_effect = rest_get

    assert finder.find_latest_gated_run(pr) is None


@pytest.mark.parametrize(
    ("status", "conclusion"),
    [
        ("waiting", None),
        ("queued", None),
        ("in_progress", None),
    ],
)
def test_find_latest_gated_run_does_not_rerun_unapproved_or_active_run(client, status, conclusion):
    run = _run(
        77,
        sha="abc123",
        age_hours=48,
        minutes=1,
        status=status,
    )
    run["conclusion"] = conclusion

    finder = _finder(client, [], jobs=[], compare_files=("README.md",))
    original_rest_get = client.rest_get.side_effect

    def rest_get(path, *args, **kwargs):
        if "/actions/workflows/ci-amd.yml/runs?" in path:
            return {"workflow_runs": [run]}
        return original_rest_get(path, *args, **kwargs)

    client.rest_get.side_effect = rest_get

    assert finder.find_latest_gated_run(_pr()) is None

    if status in ("waiting", "queued", "in_progress"):
        from airflow_breeze.utils.fork_ci_reconcile import PullRequestChangedError

        with pytest.raises(PullRequestChangedError, match="deferring release"):
            finder.find_latest_gated_run(_pr(), defer_active=True)
    else:
        assert finder.find_latest_gated_run(_pr(), defer_active=True) is None


def test_permanent_rerun_refusal_revokes_fork_ci_success(client):
    pr = _pr(
        is_draft=False,
        labels=("fork ci required", "use project ci"),
    )
    plan = Plan(
        state=ForkState.RELEASED,
        remove_labels=["fork ci required"],
        ci_passed=("pending", "Waiting for project CI", "https://run"),
    )

    client.rerun_run.side_effect = GitHubError("HTTP 410: Gone")

    apply_plan(client, pr, plan, rerun_run_id=77)

    client.set_status.assert_any_call(
        pr.number,
        pr.head_sha,
        *plan.ci_passed,
        context="CI passed",
    )
    client.remove_label.assert_called_once_with(pr.number, "fork ci required")
    assert plan.attention == ["Workflow run 77 is unavailable; project CI requires a new run"]


EXTERNAL_AUTHOR = {"author_login": "contributor", "author_association": "CONTRIBUTOR"}


@pytest.mark.parametrize(
    ("permission", "expected"),
    [
        ("admin", True),
        ("maintain", True),
        ("write", True),
        ("triage", False),
        ("read", False),
        ("none", False),
        (None, False),
    ],
)
def test_project_ci_rerun_actor_permission(client, permission, expected):
    from airflow_breeze.utils.fork_ci_reconcile import (
        is_project_ci_rerun_authorized,
    )

    client.rest_get.side_effect = [
        [
            {
                "id": 1,
                "event": "labeled",
                "created_at": "2026-12-07T10:00:00Z",
                "label": {"name": "use project ci"},
                "actor": {"login": "label-actor"},
            }
        ],
        {"permission": permission},
    ]

    assert is_project_ci_rerun_authorized(client, "apache/airflow", 77101, **EXTERNAL_AUTHOR) is expected

    client.rest_get.assert_any_call("repos/apache/airflow/collaborators/label-actor/permission")


@pytest.mark.parametrize(
    ("event", "actor"),
    [
        ("unlabeled", {"login": "maintainer"}),
        ("labeled", None),
        ("labeled", {}),
    ],
)
def test_project_ci_rerun_rejects_missing_authorization(client, event, actor):
    from airflow_breeze.utils.fork_ci_reconcile import (
        is_project_ci_rerun_authorized,
    )

    client.rest_get.side_effect = [
        [
            {
                "id": 1,
                "event": "labeled",
                "created_at": "2026-12-07T10:00:00Z",
                "label": {"name": "use project ci"},
                "actor": {"login": "maintainer"},
            },
            {
                "id": 2,
                "event": event,
                "created_at": "2026-12-07T11:00:00Z",
                "label": {"name": "use project ci"},
                "actor": actor,
            },
        ]
    ]

    assert not is_project_ci_rerun_authorized(client, "apache/airflow", 77101, **EXTERNAL_AUTHOR)

    assert client.rest_get.call_count == 1


@pytest.mark.parametrize("association", ["COLLABORATOR", "MEMBER", "OWNER"])
def test_project_ci_authorized_for_trusted_author_labelling_own_pull_request(client, association):
    from airflow_breeze.utils.fork_ci_reconcile import project_ci_authorized_at

    client.rest_get.side_effect = [
        [
            {
                "id": 1,
                "event": "labeled",
                "created_at": "2026-12-07T10:00:00Z",
                "label": {"name": "use project ci"},
                "actor": {"login": "Dev-iL"},
            }
        ],
    ]

    authorized_at = project_ci_authorized_at(
        client, "apache/airflow", 77101, author_login="dev-il", author_association=association
    )

    assert authorized_at == datetime(2026, 12, 7, 10, 0, tzinfo=UTC)
    assert client.rest_get.call_count == 1


@pytest.mark.parametrize(
    ("actor", "association"),
    [
        pytest.param("author", "CONTRIBUTOR", id="external-author-labelling-own"),
        pytest.param("author", "FIRST_TIME_CONTRIBUTOR", id="first-time-author-labelling-own"),
        pytest.param("someone-else", "COLLABORATOR", id="triager-labelling-trusted-authors-pr"),
    ],
)
def test_project_ci_label_by_author_needs_trusted_association(client, actor, association):
    from airflow_breeze.utils.fork_ci_reconcile import project_ci_authorized_at

    client.rest_get.side_effect = [
        [
            {
                "id": 1,
                "event": "labeled",
                "created_at": "2026-12-07T10:00:00Z",
                "label": {"name": "use project ci"},
                "actor": {"login": actor},
            }
        ],
        {"permission": "read"},
    ]

    assert (
        project_ci_authorized_at(
            client, "apache/airflow", 77101, author_login="author", author_association=association
        )
        is None
    )
    client.rest_get.assert_any_call(f"repos/apache/airflow/collaborators/{actor}/permission")


def test_project_ci_rerun_rejects_missing_label_history(client):
    from airflow_breeze.utils.fork_ci_reconcile import (
        is_project_ci_rerun_authorized,
    )

    client.rest_get.side_effect = [[]]

    assert not is_project_ci_rerun_authorized(client, "apache/airflow", 77101, **EXTERNAL_AUTHOR)


def test_apply_plan_approves_held_workflow_before_releasing(client):
    pr = _pr(is_draft=False, labels=("fork ci required", "use project ci"))
    plan = Plan(state=ForkState.RELEASED, remove_labels=["fork ci required"])
    calls = []
    client.approve_run.side_effect = lambda number, run_id: calls.append(("approve", number, run_id))
    client.remove_label.side_effect = lambda number, label: calls.append(("remove", number, label))

    apply_plan(client, pr, plan, approve_run_id=77)

    assert calls == [("approve", 42, 77), ("remove", 42, "fork ci required")]
    client.rerun_run.assert_not_called()


def test_find_latest_gated_run_returns_held_original_run(client):
    run = _run(77, sha="abc123", age_hours=48, minutes=1)
    run["conclusion"] = "action_required"
    finder = _finder(client, [], jobs=[], compare_files=(".github/workflows/ci-amd.yml",))
    original_rest_get = client.rest_get.side_effect

    def rest_get(path, *args, **kwargs):
        if "/actions/workflows/ci-amd.yml/runs?" in path:
            return {"workflow_runs": [run]}
        return original_rest_get(path, *args, **kwargs)

    client.rest_get.side_effect = rest_get
    held = finder.find_latest_gated_run(_pr(), defer_active=True)

    assert held is not None
    assert held.id == 77
    assert held.conclusion == "action_required"
    client.get_run_jobs.assert_not_called()


@pytest.mark.parametrize("status", [400, 401, 403, 404, 429, 500, 503])
def test_project_ci_rerun_permission_lookup_errors(client, status):
    from airflow_breeze.utils.fork_ci_reconcile import is_project_ci_rerun_authorized

    client.rest_get.side_effect = [
        [
            {
                "id": 1,
                "event": "labeled",
                "created_at": "2026-12-07T10:00:00Z",
                "label": {"name": "use project ci"},
                "actor": {"login": "label-actor"},
            }
        ],
        GitHubError(f"HTTP {status}: permission lookup failed"),
    ]

    if status == 404:
        assert not is_project_ci_rerun_authorized(client, "apache/airflow", 77101, **EXTERNAL_AUTHOR)
    else:
        with pytest.raises(GitHubError, match=f"HTTP {status}"):
            is_project_ci_rerun_authorized(client, "apache/airflow", 77101, **EXTERNAL_AUTHOR)


@pytest.mark.parametrize(
    ("message", "transient"),
    [
        ("HTTP 403: secondary rate limit", True),
        ("HTTP 429: Too Many Requests", True),
        ("HTTP 500: Internal Server Error", True),
        ("HTTP 502: Bad Gateway", True),
        ("HTTP 503: Service Unavailable", True),
        ("HTTP 504: Gateway Timeout", True),
        ("connection reset by peer", True),
        ("TLS handshake timeout", True),
        ("HTTP 403: Forbidden", False),
        ("HTTP 404: Not Found", False),
        ("HTTP 410: Gone", False),
        ("HTTP 422: Validation Failed", False),
        ("HTTP 400: Bad Request", False),
        ("workflow not rerunnable", False),
    ],
)
def test_project_ci_rerun_error_classification(message, transient):
    error = GitHubError(message)

    assert error.is_transient is transient
    assert error.is_permanent_rerun_refusal is not transient


@pytest.mark.parametrize(
    ("permission", "authorized"),
    [
        ("write", True),
        ("maintain", True),
        ("admin", True),
        ("triage", False),
        ("read", False),
    ],
)
@pytest.mark.parametrize(
    "live_change",
    [
        pytest.param(None, id="unchanged"),
        pytest.param("head", id="head-changed"),
        pytest.param("base", id="base-changed"),
        pytest.param("label", id="label-removed"),
    ],
)
def test_run_reconcile_project_ci_release_authorization(
    client, tmp_path, permission, authorized, live_change
):
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(
            _pr_node(
                1,
                labels={
                    "nodes": [
                        {"name": "fork ci required"},
                        {"name": "use project ci"},
                    ]
                },
            )
        ),
        {"pr0": {"object": None}},
        _search_result(),
    ]

    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, **kwargs):
        if path.endswith("/events?per_page=100"):
            return [
                {
                    "id": 1,
                    "event": "labeled",
                    "created_at": "2026-12-07T10:00:00Z",
                    "label": {"name": "use project ci"},
                    "actor": {"login": "label-actor"},
                }
            ]
        if path.endswith("/permission"):
            return {"permission": permission}
        if path.endswith("/pulls/1"):
            return {
                "head": {"sha": "changed-sha" if live_change == "head" else "sha1"},
                "base": {"ref": "changed-base" if live_change == "base" else "main"},
                "labels": ([] if live_change == "label" else [{"name": "use project ci"}]),
            }
        return {"state": "active"}

    client.rest_get.side_effect = rest_get

    plan = Plan(
        state=ForkState.RELEASED,
        remove_labels=["fork ci required"],
    )

    with (
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.BypassFinder.find_latest_gated_run",
            autospec=True,
            return_value=(
                mock.Mock(spec=["id", "conclusion"], id=77, conclusion=None) if authorized else None
            ),
        ) as find_latest,
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.classify",
            autospec=True,
            return_value=plan,
        ),
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started",
            autospec=True,
        ),
    ):
        run_reconcile(
            client,
            CONFIG,
            now=NOW,
            run_url="https://run",
            output_file=tmp_path / "s.json",
            workflows_dir=tmp_path,
        )

    permission_calls = [
        call for call in client.rest_get.call_args_list if call.args[0].endswith("/permission")
    ]

    if live_change is not None:
        assert not permission_calls
        find_latest.assert_not_called()
        client.rerun_run.assert_not_called()
        client.approve_run.assert_not_called()
        client.remove_label.assert_not_called()
        client.delete_run.assert_not_called()
        return

    assert len(permission_calls) == 1

    if authorized:
        client.rerun_run.assert_called_once_with(1, 77)
        client.remove_label.assert_any_call(1, "fork ci required")
        assert any(call.kwargs.get("defer_active") is True for call in find_latest.call_args_list)
    else:
        client.rerun_run.assert_not_called()
        client.approve_run.assert_not_called()
        client.remove_label.assert_called_once_with(1, "use project ci")
        assert mock.call(1, "fork ci required") not in client.remove_label.call_args_list
        assert any("committer must apply" in str(call) for call in client.create_comment.call_args_list)
        find_latest.assert_not_called()


@pytest.mark.parametrize(
    ("cutoff_offset", "should_approve"),
    [
        pytest.param(None, True, id="no-cutoff"),
        pytest.param(-1, True, id="fresh-workflow"),
        pytest.param(0, True, id="cutoff-boundary"),
        pytest.param(1, False, id="stale-workflow"),
    ],
)
@pytest.mark.parametrize("label_offset", [-1, 0, 1])
def test_run_reconcile_approves_held_project_ci(
    client, tmp_path, up_to_date_in_run_reconcile, cutoff_offset, should_approve, label_offset
):
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(
            _pr_node(
                1,
                labels={"nodes": [{"name": "fork ci required"}, {"name": "use project ci"}]},
            )
        ),
        {"pr0": {"object": None}},
        _search_result(),
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, **kwargs):
        if path.endswith("/events?per_page=100"):
            return [
                {
                    "id": 1,
                    "event": "labeled",
                    "created_at": (NOW + timedelta(seconds=label_offset)).isoformat(),
                    "label": {"name": "use project ci"},
                    "actor": {"login": "committer"},
                }
            ]
        if path.endswith("/permission"):
            return {"permission": "write"}
        if path.endswith("/pulls/1"):
            return {
                "head": {"sha": "sha1"},
                "base": {"ref": "main"},
                "labels": [{"name": "use project ci"}],
            }
        return {"state": "active"}

    client.rest_get.side_effect = rest_get
    plan = Plan(state=ForkState.RELEASED, remove_labels=["fork ci required"])
    held = mock.Mock(
        spec=["id", "conclusion", "created_at"],
        id=77,
        conclusion="action_required",
        created_at=NOW,
    )
    _, find_cutoff = up_to_date_in_run_reconcile
    if cutoff_offset is not None:
        find_cutoff.return_value = RebaseCutoff(
            (NOW + timedelta(seconds=cutoff_offset)).isoformat(),
            "test rebase cutoff",
        )
    with (
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.BypassFinder.find_latest_gated_run",
            autospec=True,
            return_value=held,
        ),
        mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True, return_value=plan),
        mock.patch("airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started", autospec=True),
    ):
        run_reconcile(
            client,
            CONFIG,
            now=NOW,
            run_url="https://run",
            output_file=tmp_path / "s.json",
            workflows_dir=tmp_path,
        )

    if label_offset <= 0:
        client.approve_run.assert_not_called()
        client.rerun_run.assert_not_called()
        client.remove_label.assert_not_called()
        return

    if should_approve:
        client.approve_run.assert_called_once_with(1, 77)
    else:
        client.approve_run.assert_not_called()
        assert any(
            call.args[2] == "failure" and call.kwargs.get("context") == CI_PASSED_CONTEXT
            for call in client.set_status.call_args_list
        )
    client.rerun_run.assert_not_called()
    client.remove_label.assert_any_call(1, "fork ci required")


@pytest.mark.parametrize("project_ci_started", [False, True])
def test_read_project_ci_run_url_checks_actual_jobs(client, project_ci_started):
    client.rest_get.side_effect = [
        [],
        {"workflow_runs": [_run_json(9)]},
    ]
    client.get_run_jobs.return_value = [_job("Build info", "success")] if project_ci_started else GATED_JOBS

    expected = "https://github.com/apache/airflow/actions/runs/9" if project_ci_started else None

    assert read_project_ci_run_url(client, REPO, "sha1") == expected
    client.get_run_jobs.assert_called_once_with(REPO, 9)


def _floor_pr(number, merged):
    return {"number": number, "mergedAt": merged}


@pytest.mark.parametrize(
    ("behind_date", "floor_prs", "expected"),
    [
        pytest.param(None, [], None, id="nothing-on-main"),
        pytest.param(
            "2026-11-10T12:00:00Z",
            [_floor_pr(7, "2026-11-09T10:00:00Z")],
            RebaseCutoff("2026-11-10T12:00:00+00:00", STALE_BEHIND_REASON),
            id="main-moved-far-since-the-floor",
        ),
        pytest.param(
            "2026-11-10T12:00:00Z",
            [_floor_pr(7, "2026-11-09T10:00:00Z"), _floor_pr(8, "2026-11-11T08:00:00Z")],
            RebaseCutoff("2026-11-11T08:00:00+00:00", stale_floor_reason(8)),
            id="newest-labelled-merge-wins",
        ),
        pytest.param(
            "2026-11-10T12:00:00Z",
            [_floor_pr(7, "2026-11-10T12:00:00Z")],
            RebaseCutoff("2026-11-10T12:00:00+00:00", stale_floor_reason(7)),
            id="floor-reason-wins-a-tie",
        ),
        pytest.param(
            None,
            [_floor_pr(7, "2026-11-09T10:00:00Z"), _floor_pr(9, None)],
            RebaseCutoff("2026-11-09T10:00:00+00:00", stale_floor_reason(7)),
            id="short-main-has-only-a-floor",
        ),
    ],
)
def test_find_rebase_cutoff(client, behind_date, floor_prs, expected):
    client.rest_get.return_value = (
        [{"sha": "x", "commit": {"committer": {"date": behind_date}}}] if behind_date else []
    )
    client.graphql.return_value = _search_result(*floor_prs)

    assert find_rebase_cutoff(client, REPO) == expected
    client.rest_get.assert_called_once_with(f"repos/{REPO}/commits?sha=main&per_page=1&page=300")
    assert client.graphql.call_args.args[1]["q"] == (
        f'repo:{REPO} is:pr is:merged base:main label:"must rebase"'
    )


MAIN_SHAS = [f"m{index:03d}" for index in range(MAX_BEHIND_COMMITS + 30)]
MAIN_PAGES = -(-MAX_BEHIND_COMMITS // 100)


def _main_pages(*_args, **_kwargs):
    url = _args[-1]
    page = int(url.rsplit("page=", 1)[1])
    return [{"sha": sha} for sha in MAIN_SHAS[(page - 1) * 100 : page * 100]]


def _floor_commit_pr(number, merged, oid):
    return {"number": number, "mergedAt": merged, "mergeCommit": {"oid": oid}}


@pytest.mark.parametrize(
    ("floor_prs", "sha", "expected"),
    [
        pytest.param([], "m000", None, id="tip"),
        pytest.param([], MAIN_SHAS[MAX_BEHIND_COMMITS - 1], None, id="just-close-enough"),
        pytest.param([], MAIN_SHAS[MAX_BEHIND_COMMITS], STALE_BEHIND_REASON, id="too-far-behind"),
        pytest.param([], "unknown", STALE_BEHIND_REASON, id="not-on-recent-main"),
        pytest.param(
            [_floor_commit_pr(8, "2026-11-11T08:00:00Z", "m050")], "m050", None, id="the-floor-itself"
        ),
        pytest.param(
            [_floor_commit_pr(8, "2026-11-11T08:00:00Z", "m050")],
            "m051",
            stale_floor_reason(8),
            id="before-the-floor",
        ),
        pytest.param(
            [
                _floor_commit_pr(7, "2026-11-12T08:00:00Z", "m030"),
                _floor_commit_pr(8, "2026-11-11T08:00:00Z", "m050"),
            ],
            "m040",
            stale_floor_reason(7),
            id="newest-floor-wins",
        ),
        pytest.param(
            [_floor_commit_pr(8, "2026-11-01T08:00:00Z", "older")],
            "m150",
            None,
            id="floor-older-than-the-window",
        ),
    ],
)
def test_stale_base_finder(client, floor_prs, sha, expected):
    client.rest_get.side_effect = _main_pages
    client.graphql.return_value = _search_result(*floor_prs)
    finder = StaleBaseFinder(client, REPO)

    assert finder.find_reason(sha) == expected
    assert finder.find_reason(sha) == expected
    assert [call.args[0] for call in client.rest_get.call_args_list] == [
        f"repos/{REPO}/commits?sha=main&per_page=100&page={page}" for page in range(1, MAIN_PAGES + 1)
    ]


def test_stale_base_finder_says_when_main_cannot_be_read(client):
    client.rest_get.side_effect = GitHubError("HTTP 502")
    finder = StaleBaseFinder(client, REPO)

    with pytest.raises(MainUnreadableError):
        finder.find_reason("m500")
    with pytest.raises(MainUnreadableError):
        finder.find_reason("m500")
    client.rest_get.assert_called_once()


@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
@pytest.mark.parametrize(
    ("page", "noted"),
    [
        pytest.param([{"sha": "m000"}], False, id="read"),
        pytest.param([{"oid": "m000"}], True, id="unexpected-response"),
    ],
)
def test_run_reconcile_notes_once_that_main_cannot_be_read(
    mock_classify, mock_reporter, client, tmp_path, page, noted
):
    def judge_twice(*_args, find_stale_base, **_kwargs):
        client.rest_get.side_effect = lambda *_: page
        client.graphql.side_effect = lambda *_: _search_result()
        for _ in range(2):
            with contextlib.suppress(MainUnreadableError):
                find_stale_base("m000")
        return Plan(state=ForkState.RUNNING)

    mock_classify.side_effect = judge_twice
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []

    _reconcile_with_reporter(client, tmp_path)

    output = tmp_path / "s.json"
    text = output.read_text() if output.exists() else ""
    assert text.count("checking that fork CI tested a recent main failed: KeyError") == noted


@pytest.mark.parametrize(
    ("suites", "expected"),
    [
        pytest.param([], None, id="no-run"),
        pytest.param(
            [_passed_suite(5, created="2026-11-10T10:00:00Z")],
            PassedRun(PROJECT_PASSED_URL, "2026-11-10T10:00:00Z", "2026-11-10T10:00:00Z"),
            id="green",
        ),
        pytest.param(
            [
                _passed_suite(4, created="2026-11-09T10:00:00Z"),
                _passed_suite(5, created="2026-11-10T10:00:00Z"),
            ],
            PassedRun(PROJECT_PASSED_URL, "2026-11-10T10:00:00Z", "2026-11-09T10:00:00Z"),
            id="earliest-green-kept",
        ),
        pytest.param(
            [_passed_suite(5), _passed_suite(6, created="2026-11-10T11:00:00Z", conclusion="FAILURE")],
            None,
            id="newer-failure-hides-older-green",
        ),
        pytest.param(
            [_passed_suite(5), _passed_suite(6, created="2026-11-10T11:00:00Z", event="push")],
            PassedRun(PROJECT_PASSED_URL, "2026-11-10T10:00:00Z", "2026-11-10T10:00:00Z"),
            id="push-run-ignored",
        ),
        pytest.param(
            [_passed_suite(5), _passed_suite(6, created="2026-11-10T11:00:00Z", conclusion=None)],
            PassedRun(PROJECT_PASSED_URL, "2026-11-10T10:00:00Z", "2026-11-10T10:00:00Z"),
            id="run-without-the-job-ignored",
        ),
        pytest.param(
            [_passed_suite(6, path=".github/workflows/other.yml")], None, id="other-workflow-ignored"
        ),
    ],
)
def test_find_passed_run(suites, expected):
    assert find_passed_run(_passed_node(suites=suites)) == expected


def test_up_to_date_query_filters_check_suites_by_app_only():
    query = UP_TO_DATE_QUERY % {"context": CI_PASSED_CONTEXT, "app_id": GITHUB_ACTIONS_APP_ID}

    assert f"checkSuites(first: 20, filterBy: {{appId: {GITHUB_ACTIONS_APP_ID}}})" in query


def _passed_runs_rest_get(checks, runs):
    def rest_get(path, paginate=False, items_key=None):
        if "/check-runs?" in path:
            return {"check_runs": [{"check_suite": {"id": i}, "conclusion": c} for i, c in checks]}
        if "/actions/runs?" in path:
            return {"workflow_runs": runs}
        raise AssertionError(path)

    return rest_get


def _rest_run(suite_id, created, path=".github/workflows/ci-amd.yml"):
    return {
        "check_suite_id": suite_id,
        "created_at": created,
        "path": path,
        "html_url": f"https://github.com/apache/airflow/actions/runs/{suite_id}",
    }


@pytest.mark.parametrize(
    ("checks", "runs", "expected"),
    [
        pytest.param([], [_rest_run(5, "2026-11-10T10:00:00Z")], None, id="no-ci-passed-job"),
        pytest.param(
            [(5, "success")],
            [_rest_run(5, "2026-11-10T10:00:00Z")],
            PassedRun(PROJECT_PASSED_URL, "2026-11-10T10:00:00Z", "2026-11-10T10:00:00Z"),
            id="green",
        ),
        pytest.param(
            [(5, "success"), (6, "failure")],
            [_rest_run(5, "2026-11-10T10:00:00Z"), _rest_run(6, "2026-11-10T11:00:00Z")],
            None,
            id="newer-failure-hides-older-green",
        ),
        pytest.param(
            [(5, "success"), (6, "failure")],
            [
                _rest_run(5, "2026-11-10T10:00:00Z"),
                _rest_run(6, "2026-11-10T11:00:00Z", path=".github/workflows/other.yml"),
            ],
            PassedRun(PROJECT_PASSED_URL, "2026-11-10T10:00:00Z", "2026-11-10T10:00:00Z"),
            id="other-workflow-ignored",
        ),
    ],
)
def test_read_passed_run(client, checks, runs, expected):
    client.rest_get.side_effect = _passed_runs_rest_get(checks, runs)

    assert read_passed_run(client, REPO, "sha1") == expected


CUTOFF = RebaseCutoff("2026-11-10T12:00:00Z", stale_floor_reason(77463))
STALE = ("failure", CI_PASSED_STALE_DOCS_URL, stale_ci_passed_description(stale_floor_reason(77463)))
OLD_RUN = "2026-11-10T10:00:00Z"
NEW_RUN = "2026-11-10T13:00:00Z"


def _up_node(number=1, *, base="main", created=OLD_RUN, green=True, **kwargs):
    suites = [_passed_suite(5, created=created)] if green else []
    node = _passed_node(number, suites=suites, **kwargs)
    node["baseRefName"] = base
    return node


@pytest.mark.parametrize(
    ("node", "cutoff", "expected"),
    [
        pytest.param(_up_node(green=False), CUTOFF, None, id="no-green-run-is-left-alone"),
        pytest.param(_up_node(), CUTOFF, STALE, id="stale-is-blocked"),
        pytest.param(
            _up_node(state="FAILURE", description=STALE[2]), CUTOFF, None, id="stale-already-blocked"
        ),
        pytest.param(_up_node(created=NEW_RUN), CUTOFF, None, id="recent-is-left-alone"),
        pytest.param(
            _up_node(created=NEW_RUN, state="FAILURE", description=STALE[2]),
            CUTOFF,
            PASSED,
            id="recent-green-run-unblocks",
        ),
        pytest.param(
            _up_node(base="v3-4-test", state="FAILURE", description=STALE[2]),
            CUTOFF,
            PASSED,
            id="retargeted-away-from-main-unblocks",
        ),
        pytest.param(_up_node(base="v3-4-test"), CUTOFF, None, id="other-base-is-not-checked"),
        pytest.param(_up_node(state="FAILURE", description=STALE[2]), None, PASSED, id="no-cutoff-unblocks"),
        pytest.param(
            _up_node(created=NEW_RUN, state="PENDING", description=WAITING[2]),
            CUTOFF,
            None,
            id="other-status-is-left-alone",
        ),
    ],
)
def test_report_ci_up_to_date(client, node, cutoff, expected):
    client.graphql.return_value = _search_result(node)

    written = report_ci_up_to_date(client, repo=REPO, attention=[], cutoff=cutoff)

    assert written == ([1] if expected else [])
    if expected is None:
        client.set_status.assert_not_called()
    else:
        client.set_status.assert_called_once_with(1, "sha1", *expected, context=CI_PASSED_CONTEXT)
    search = client.graphql.call_args.args[1]["q"]
    assert "-is:draft" in search
    assert "review:" not in search
    assert '-label:"fork ci required"' in search


def test_report_ci_up_to_date_reads_an_unlisted_head_from_rest(client):
    client.graphql.return_value = _search_result(_up_node(oid="older"))

    def rest_get(path, paginate=False, items_key=None):
        if "/status?" in path:
            return []
        return _passed_runs_rest_get([(5, "success")], [_rest_run(5, OLD_RUN)])(path)

    client.rest_get.side_effect = rest_get

    assert report_ci_up_to_date(client, repo=REPO, attention=[], cutoff=CUTOFF) == [1]
    client.set_status.assert_called_once_with(1, "sha1", *STALE, context=CI_PASSED_CONTEXT)
    assert all("sha1" in c.args[0] for c in client.rest_get.call_args_list)


def _shared(number, base, created=OLD_RUN, **kwargs):
    node = _up_node(number, base=base, created=created, **kwargs)
    node["headRefOid"] = "shared"
    node["commits"]["nodes"][0]["commit"]["oid"] = "shared"
    return node


@pytest.mark.parametrize(
    ("nodes", "expected"),
    [
        pytest.param(
            [
                _shared(1, "v3-4-test", state="FAILURE", description=STALE[2]),
                _shared(2, "main", state="FAILURE", description=STALE[2]),
            ],
            None,
            id="release-pr-does-not-withdraw-the-main-request",
        ),
        pytest.param(
            [_shared(1, "v3-4-test"), _shared(2, "main")],
            STALE,
            id="shared-head-blocked-once",
        ),
    ],
)
def test_report_ci_up_to_date_decides_once_per_head_commit(client, nodes, expected):
    client.graphql.return_value = _search_result(*nodes)

    written = report_ci_up_to_date(client, repo=REPO, attention=[], cutoff=CUTOFF)

    if expected is None:
        client.set_status.assert_not_called()
    else:
        client.set_status.assert_called_once_with(1, "shared", *expected, context=CI_PASSED_CONTEXT)
        assert written == [1]


def _head(bases, *, started=NEW_RUN, earliest=OLD_RUN, description=None, state=""):
    return HeadCommit([1], set(bases), PassedRun(PROJECT_PASSED_URL, started, earliest), state, description)


@pytest.mark.parametrize(
    ("head", "expected"),
    [
        pytest.param(_head({"main"}), STALE, id="judged-by-earliest-green"),
        pytest.param(_head({"main"}, earliest=NEW_RUN), None, id="all-green-runs-recent"),
        pytest.param(_head({"main", "v3-4-test"}), STALE, id="shared-head-judged-by-earliest-green"),
        pytest.param(
            _head({"v3-4-test"}, state="failure", description=STALE[2]),
            PASSED,
            id="no-main-pull-request-unblocks",
        ),
        pytest.param(
            _head({"main", "v3-4-test"}, earliest=NEW_RUN, state="failure", description=STALE[2]),
            PASSED,
            id="shared-head-unblocked-when-all-green-runs-are-recent",
        ),
        pytest.param(
            HeadCommit([1], {"main"}, None, "pending", STALE[2]), None, id="no-green-run-leaves-the-status"
        ),
    ],
)
def test_decide_up_to_date_status(head, expected):
    assert decide_up_to_date_status(head, CUTOFF) == expected


def test_report_ci_up_to_date_skips_a_head_commit_it_could_not_read(client):
    unlisted = _shared(1, "main", oid="older")
    unlisted["commits"]["nodes"][0]["commit"]["oid"] = "older"
    client.graphql.return_value = _search_result(
        unlisted, _shared(2, "v3-4-test", state="FAILURE", description=STALE[2])
    )
    client.rest_get.side_effect = GitHubError("gh api failed: HTTP 502")
    attention: list[tuple[int, str]] = []

    assert report_ci_up_to_date(client, repo=REPO, attention=attention, cutoff=CUTOFF) == []
    client.set_status.assert_not_called()
    assert attention == [(1, "up-to-date `CI passed` not read: GitHubError: HTTP 502")]


def test_report_ci_up_to_date_keeps_going_after_an_error(client):
    client.graphql.return_value = _search_result(_up_node(1), _up_node(2))
    client.set_status.side_effect = [GitHubError("gh api failed: HTTP 502"), None]
    attention: list[tuple[int, str]] = []

    written = report_ci_up_to_date(client, repo=REPO, attention=attention, cutoff=CUTOFF)

    assert written == [2]
    assert attention == [(1, "up-to-date `CI passed` not updated: GitHubError: HTTP 502")]


def test_report_ci_up_to_date_stops_at_the_budget(client):
    client.graphql.return_value = _search_result(*(_up_node(n) for n in (1, 2, 3)))

    written = report_ci_up_to_date(client, repo=REPO, attention=[], cutoff=CUTOFF, budget=2)

    assert written == [1, 2]


@pytest.mark.parametrize(
    ("raises", "has_alerts"),
    [pytest.param(False, False, id="checked"), pytest.param(True, True, id="failure-is-reported")],
)
def test_run_reconcile_checks_that_pull_requests_tested_a_recent_main(
    client, tmp_path, up_to_date_in_run_reconcile, raises, has_alerts
):
    output = tmp_path / "slack-message.json"
    client.graphql.side_effect = [_search_result(), _search_result(), _search_result(), _search_result()]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    report, find_cutoff = up_to_date_in_run_reconcile
    find_cutoff.return_value = CUTOFF
    if raises:
        report.side_effect = GitHubError("gh api failed: HTTP 502")

    assert (
        run_reconcile(
            client, CONFIG, now=NOW, run_url="https://run", output_file=output, workflows_dir=tmp_path
        )
        is has_alerts
    )
    find_cutoff.assert_called_once_with(client, REPO)
    report.assert_called_once_with(client, repo=REPO, attention=mock.ANY, cutoff=CUTOFF)
    if has_alerts:
        assert "checking that pull requests tested a recent main failed" in output.read_text()


def _review(association, submitted_at="2026-11-09T10:00:00Z", login="reviewer", state="COMMENTED"):
    return {
        "submittedAt": submitted_at,
        "state": state,
        "author": {"login": login},
        "authorAssociation": association,
    }


def test_parse_pull_request_reads_the_latest_maintainer_review():
    node = _pr_node(
        1,
        turnReviews={
            "nodes": [
                _review("MEMBER", "2026-11-08T10:00:00Z"),
                _review("COLLABORATOR", "2026-11-09T10:00:00Z", state="APPROVED"),
                _review("MEMBER", "2026-11-09T11:00:00Z", state="DISMISSED"),
                _review("CONTRIBUTOR", "2026-11-10T10:00:00Z"),
                _review("MEMBER", "2026-11-10T11:00:00Z", login="github-actions[bot]"),
                _review("MEMBER", None),
                _review("MEMBER", "2026-11-10T09:00:00Z", login="Someone"),
            ]
        },
    )

    pr = parse_pull_request(node)

    assert pr.last_maintainer_review_at == datetime(2026, 11, 9, 10, 0, tzinfo=UTC)
    assert pr.last_maintainer_review_state == "APPROVED"
    assert pr.last_author_activity_at == datetime(2026, 11, 10, 9, 0, tzinfo=UTC)


def test_parse_pull_request_reads_the_authors_last_activity_and_ready_for_review():
    node = _pr_node(
        1,
        timelineItems={"nodes": [{"__typename": "ReadyForReviewEvent", "createdAt": "2026-11-07T10:00:00Z"}]},
        latestComments={
            "nodes": [
                {"createdAt": "2026-11-08T10:00:00Z", "author": {"login": "someone"}},
                {"createdAt": "2026-11-09T10:00:00Z", "author": {"login": "reviewer"}},
            ]
        },
        comments={
            "nodes": [
                {
                    "databaseId": 1,
                    "body": "hi",
                    "createdAt": "2026-11-06T10:00:00Z",
                    "author": {"login": "someone"},
                }
            ]
        },
    )

    pr = parse_pull_request(node)

    assert pr.last_ready_for_review_at == datetime(2026, 11, 7, 10, 0, tzinfo=UTC)
    assert pr.last_author_activity_at == datetime(2026, 11, 8, 10, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("marker", "plan_marker", "review_days_ago", "close", "expected_days_ago"),
    [
        pytest.param(_marker("needs_project_ci", days_ago=5), None, None, False, 5, id="needs-project-ci"),
        pytest.param(
            _marker("needs_project_ci", days_ago=5), None, 2, False, None, id="reviewed-since-unanswered"
        ),
        pytest.param(_marker("needs_project_ci", days_ago=5), None, 9, False, 5, id="reviewed-before"),
        pytest.param(
            _marker("running", days_ago=5),
            _marker("needs_project_ci", days_ago=0),
            None,
            False,
            0,
            id="entered-in-this-run",
        ),
        pytest.param(_marker("failed", days_ago=5), None, None, False, None, id="authors-turn"),
        pytest.param(
            _marker("needs_project_ci", days_ago=5, sha="old"), None, None, False, None, id="older-head"
        ),
        pytest.param(_marker("needs_project_ci", days_ago=5), None, None, True, None, id="closing"),
        pytest.param(None, None, None, False, None, id="no-marker"),
    ],
)
def test_find_maintainer_turn_wait(marker, plan_marker, review_days_ago, close, expected_days_ago):
    review = None if review_days_ago is None else NOW - timedelta(days=review_days_ago)
    pr = _pr(marker=marker, last_maintainer_review_at=review)
    plan = Plan(
        marker_comment=None if plan_marker is None else render_marker(plan_marker) + "\n\ntext",
        close=close,
    )

    wait = find_maintainer_turn_wait(pr, plan)

    if expected_days_ago is None:
        assert wait is None
    else:
        assert wait == MaintainerTurnWait(
            number=42,
            since=NOW - timedelta(days=expected_days_ago),
            action="review and add `use project ci`",
        )


@pytest.mark.parametrize(
    ("days_ago", "expected_days_ago"),
    [
        pytest.param({"ready": 2}, 2, id="ready-for-review-restarts-the-wait"),
        pytest.param({"review": 2, "author": 3}, None, id="review-the-author-has-not-answered"),
        pytest.param({"review": 2, "author": 1}, 2, id="review-the-author-answered"),
        pytest.param({"review": 2, "ready": 1}, 1, id="marked-ready-after-the-review"),
        pytest.param({"review": 2, "author": 3, "approved": 0}, 2, id="approval-the-author-has-not-answered"),
    ],
)
def test_find_maintainer_turn_wait_follows_the_author(days_ago, expected_days_ago):
    def ago(key):
        return NOW - timedelta(days=days_ago[key]) if key in days_ago else None

    pr = _pr(
        marker=_marker("needs_project_ci", days_ago=5),
        last_maintainer_review_at=ago("review"),
        last_maintainer_review_state="APPROVED" if "approved" in days_ago else "CHANGES_REQUESTED",
        last_author_activity_at=ago("author"),
        last_ready_for_review_at=ago("ready"),
    )

    wait = find_maintainer_turn_wait(pr, Plan())

    if expected_days_ago is None:
        assert wait is None
    else:
        assert wait is not None
        assert wait.since == NOW - timedelta(days=expected_days_ago)


@pytest.mark.parametrize(
    ("ci_passed_state", "plan_ci_passed", "listed"),
    [
        pytest.param("success", None, True, id="success"),
        pytest.param("pending", None, False, id="asks-to-rebase"),
        pytest.param("pending", ("success", RUN_URL, "passed"), True, id="success-written-this-run"),
        pytest.param("success", STALE_REBASE_NEEDED, False, id="rebase-asked-this-run"),
    ],
)
def test_find_maintainer_turn_wait_lists_a_green_run_only_while_ci_passed_says_success(
    ci_passed_state, plan_ci_passed, listed
):
    pr = _pr(
        is_draft=False,
        ci_passed_state=ci_passed_state,
        marker=Marker("green", "abc123", NOW - timedelta(days=5), base=CURRENT_BASE),
    )

    wait = find_maintainer_turn_wait(pr, Plan(ci_passed=plan_ci_passed))

    assert (wait is not None) is listed


@pytest.mark.parametrize(
    ("stale", "listed"),
    [
        pytest.param(STALE_BEHIND_REASON, False, id="main-moved-on"),
        pytest.param(None, True, id="still-current"),
    ],
)
def test_a_green_run_on_a_base_main_left_behind_is_not_in_the_digest(stale, listed):
    state, _, description = CI_PASSED
    pr = _pr(
        is_draft=False,
        ci_passed_state=state,
        ci_passed_description=description,
        current_status=GREEN_STATUS,
        marker=Marker("green", "abc123", NOW - timedelta(days=5), base=CURRENT_BASE),
    )
    plan = classify(
        pr,
        GREEN,
        config=CONFIG,
        now=NOW,
        repo=REPO,
        find_bypass_run=lambda: None,
        changes_ci_files=lambda: False,
        compare_base=lambda: pytest.fail("the base was compared again"),
        find_stale_base=lambda sha: stale,
    )

    assert (find_maintainer_turn_wait(pr, plan) is not None) is listed


def test_build_maintainer_turn_digest_lists_the_longest_waits_first():
    waits = [
        MaintainerTurnWait(number=number, since=NOW - timedelta(days=days), action="act")
        for number, days in [
            (1, 3),
            (2, 10),
            (3, 4),
            *((100 + n, 5) for n in range(MAINTAINER_TURN_DIGEST_MAX_ITEMS)),
        ]
    ]

    items, more = build_maintainer_turn_digest(waits, now=NOW)

    assert items[0] == (2, "10 days: act")
    assert items[1:] == [(100 + n, "5 days: act") for n in range(MAINTAINER_TURN_DIGEST_MAX_ITEMS - 1)]
    assert more == 2


def test_build_slack_payload_shows_the_digest_and_how_many_more():
    payload = build_slack_payload(
        unknown=[],
        attention=[],
        waiting=[(7, "5 days: review")],
        waiting_more=3,
        repo=REPO,
        run_url="https://run",
        channel="c",
    )

    assert payload["blocks"][1]["text"]["text"] == (
        "*Waiting for maintainers for more than 3 days (daily digest, longest first):*\n"
        f"• <https://github.com/{REPO}/pull/7|#7>: 5 days: review\n"
        "_and 3 more_"
    )


@pytest.mark.parametrize(
    ("previous", "digest_date", "targeted", "expected"),
    [
        pytest.param({}, "2026-11-10", False, "2026-11-10", id="posted"),
        pytest.param({DIGEST_DATE_KEY: "2026-11-09"}, None, False, "2026-11-09", id="kept"),
        pytest.param({DIGEST_DATE_KEY: "2026-11-09"}, None, True, "2026-11-09", id="kept-by-targeted-run"),
        pytest.param({}, None, False, None, id="never-posted"),
    ],
)
def test_drop_reported_records_the_digest_day(tmp_path, previous, digest_date, targeted, expected):
    reported_file = tmp_path / "reported.json"
    reported_file.write_text(json.dumps(previous))

    drop_reported(
        reported_file, unknown=[], attention=[], notes=[], targeted=targeted, digest_date=digest_date
    )

    assert json.loads(reported_file.read_text()).get(DIGEST_DATE_KEY) == expected


@pytest.mark.parametrize(
    ("now", "recorded", "posted"),
    [
        pytest.param(NOW, None, True, id="first-run-of-the-day"),
        pytest.param(NOW, NOW.date().isoformat(), False, id="already-posted-today"),
        pytest.param(NOW.replace(hour=7), None, False, id="before-the-hour"),
        pytest.param(NOW, "2026-11-09", True, id="posted-yesterday"),
    ],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.find_maintainer_turn_wait", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_posts_the_maintainer_turn_digest_once_a_day(
    mock_classify, mock_reporter, mock_wait, client, tmp_path, now, recorded, posted
):
    mock_classify.return_value = Plan(state=ForkState.GREEN)
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    client.dry_run = False
    mock_wait.return_value = MaintainerTurnWait(number=1, since=now - timedelta(days=4), action="review")
    reported_file = tmp_path / "reported.json"
    reported_file.write_text(json.dumps({} if recorded is None else {DIGEST_DATE_KEY: recorded}))
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1, headRepository={"nameWithOwner": "someone/airflow"})),
        _search_result(),
        {"pr0": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.return_value = {"state": "active"}

    has_alerts = run_reconcile(
        client,
        CONFIG,
        now=now,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
        reported_file=reported_file,
    )

    assert has_alerts is posted
    if posted:
        assert "#1>: 4 days: review" in (tmp_path / "s.json").read_text()
    expected_record = now.date().isoformat() if posted else recorded
    assert json.loads(reported_file.read_text()).get(DIGEST_DATE_KEY) == expected_record


@pytest.mark.parametrize(
    ("now", "posted"),
    [
        pytest.param(NOW.replace(hour=9), False, id="left-to-the-next-run"),
        pytest.param(NOW.replace(hour=12), True, id="posted-at-the-cut-off"),
    ],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.find_maintainer_turn_wait", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.JobStatusReporter", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_leaves_the_digest_while_a_pull_request_could_not_be_read(
    mock_classify, mock_reporter, mock_wait, client, tmp_path, now, posted
):
    mock_classify.side_effect = [Plan(state=ForkState.GREEN), RuntimeError("rate limited")]
    mock_reporter.return_value.report.return_value = None
    mock_reporter.return_value.deferred = []
    mock_reporter.return_value.delayed = []
    client.dry_run = False
    mock_wait.return_value = MaintainerTurnWait(number=1, since=now - timedelta(days=4), action="review")
    reported_file = tmp_path / "reported.json"
    reported_file.write_text(json.dumps({DIGEST_DATE_KEY: "2026-11-09"}))
    fork = {"headRepository": {"nameWithOwner": "someone/airflow"}}
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1, **fork), _pr_node(2, **fork)),
        _search_result(),
        {"pr0": {"object": None}, "pr1": {"object": None}},
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.return_value = {"state": "active"}

    run_reconcile(
        client,
        CONFIG,
        now=now,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
        reported_file=reported_file,
    )

    message = (tmp_path / "s.json").read_text()
    assert ("#1>: 4 days: review" in message) is posted
    assert ("1 pull requests could not be read this run, so the list may miss some" in message) is posted
    expected_record = now.date().isoformat() if posted else "2026-11-09"
    assert json.loads(reported_file.read_text()).get(DIGEST_DATE_KEY) == expected_record


@pytest.mark.parametrize(
    ("newer_jobs", "expected_id"),
    [
        pytest.param(
            CANCELLED_JOBS,
            77,
            id="cancelled-gate-only-duplicate",
        ),
        pytest.param(
            [_job("Build info", "cancelled")],
            None,
            id="cancelled-after-project-ci-started",
        ),
    ],
)
def test_find_latest_gated_run_handles_cancelled_duplicate(client, newer_jobs, expected_id):
    older = _run(77, sha="abc123", age_hours=2)
    older["conclusion"] = "success"

    newer = _run(78, sha="abc123", age_hours=1)
    newer["conclusion"] = "cancelled"

    finder = _finder(client, [], jobs=GATED_JOBS, compare_files=("README.md",))
    original_rest_get = client.rest_get.side_effect

    def rest_get(path, *args, **kwargs):
        if "/actions/workflows/ci-amd.yml/runs?" in path:
            return {"workflow_runs": [newer, older]}
        return original_rest_get(path, *args, **kwargs)

    client.rest_get.side_effect = rest_get
    client.get_run_jobs.side_effect = lambda repo, run_id: newer_jobs if run_id == 78 else GATED_JOBS

    result = finder.find_latest_gated_run(_pr())

    assert (result.id if result is not None else None) == expected_id


@pytest.mark.parametrize(
    "authorization",
    ["authorized", "unauthorized", "lookup-error"],
)
def test_discover_validates_early_project_ci_label(client, authorization):
    config = GateConfig(
        enabled=True,
        enabled_since=datetime(2026, 10, 1, tzinfo=UTC),
    )
    node = _pr_node(
        1,
        labels={"nodes": [{"name": "use project ci"}]},
    )
    client.graphql.side_effect = [
        _search_result(node),
        _search_result(),
    ]
    configs = BaseGateConfigs(
        client,
        repo=REPO,
        default_branch="main",
        default_config=config,
    )
    unknown = []

    with mock.patch(
        "airflow_breeze.utils.fork_ci_reconcile.is_project_ci_rerun_authorized",
        autospec=True,
        return_value=authorization == "authorized",
    ) as authorize:
        if authorization == "lookup-error":
            authorize.side_effect = GitHubError("HTTP 403: permission lookup failed")

        discovery = discover_by_search(
            client,
            configs,
            repo=REPO,
            now=NOW,
            unknown=unknown,
        )

    authorize.assert_called_once_with(
        client, REPO, 1, author_login="someone", author_association="CONTRIBUTOR"
    )

    if authorization == "unauthorized":
        assert discovery.labelled == [1]
        client.remove_label.assert_called_once_with(1, "use project ci")
        client.add_labels.assert_called_once_with(1, ["fork ci required"])
        client.create_comment.assert_called_once()
        assert not unknown
    elif authorization == "authorized":
        assert discovery.labelled == [1]
        client.remove_label.assert_not_called()
        client.add_labels.assert_called_once_with(1, ["fork ci required"])
        client.create_comment.assert_not_called()
        assert not unknown
    else:
        assert discovery.labelled == []
        client.remove_label.assert_not_called()
        client.add_labels.assert_not_called()
        client.create_comment.assert_not_called()
        assert bool(unknown) == (authorization == "lookup-error")


@pytest.mark.parametrize(
    ("jobs", "deferred"),
    [
        pytest.param(
            [_job("Build info", "success")],
            False,
            id="project-ci-started",
        ),
        pytest.param(
            [_job("Fork CI gate", "success")],
            True,
            id="gate-only",
        ),
        pytest.param(
            [_job("Build info", "skipped")],
            True,
            id="incomplete-skipped-job",
        ),
        pytest.param(
            [],
            True,
            id="empty-job-list",
        ),
    ],
)
def test_find_latest_gated_run_does_not_defer_started_project_ci(client, jobs, deferred):
    run = _run(
        77,
        sha="abc123",
        age_hours=48,
        minutes=1,
        status="in_progress",
    )

    finder = _finder(
        client,
        [],
        jobs=jobs,
        compare_files=("README.md",),
    )
    original_rest_get = client.rest_get.side_effect

    def rest_get(path, *args, **kwargs):
        if "/actions/workflows/ci-amd.yml/runs?" in path:
            return {"workflow_runs": [run]}
        return original_rest_get(path, *args, **kwargs)

    client.rest_get.side_effect = rest_get

    if deferred:
        from airflow_breeze.utils.fork_ci_reconcile import PullRequestChangedError

        with pytest.raises(PullRequestChangedError, match="deferring release"):
            finder.find_latest_gated_run(_pr(), defer_active=True)
    else:
        assert finder.find_latest_gated_run(_pr(), defer_active=True) is None


@pytest.mark.parametrize(
    ("live_attempt", "deleted"),
    [pytest.param(2, True, id="approved-attempt"), pytest.param(3, False, id="re-run-since")],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.BypassFinder._get_jobs", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.BypassFinder.find_gated_runs", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_deletes_gated_run_approved_after_waiting(
    mock_classify, mock_find_gated_runs, mock_get_jobs, client, tmp_path, live_attempt, deleted
):
    mock_classify.return_value = Plan(state=ForkState.GREEN)
    mock_find_gated_runs.return_value = [parse_workflow_run(_run(77, sha="sha1", minutes=1, run_attempt=2))]
    mock_get_jobs.return_value = GATED_JOBS
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1, headRepository={"nameWithOwner": "someone/airflow"})),
        {"pr0": {"object": None}},
        _search_result(),
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]
    client.rest_get.side_effect = lambda path, **_: (
        {"run_attempt": live_attempt, "status": "completed", "head_sha": "sha1"}
        if path.endswith("/actions/runs/77")
        else {"state": "active"}
    )

    run_reconcile(
        client,
        CONFIG,
        now=NOW,
        run_url="https://run",
        output_file=tmp_path / "s.json",
        workflows_dir=tmp_path,
    )

    assert client.delete_run.call_args_list == ([mock.call(1, 77)] if deleted else [])


@pytest.mark.parametrize(
    ("budget", "released"),
    [pytest.param(2, True, id="within-budget"), pytest.param(1, False, id="left-for-a-later-run")],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.project_ci_authorized_at", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.BypassFinder.find_latest_gated_run", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_starts_project_ci_with_its_release_or_keeps_the_gated_run(
    mock_classify, mock_find_latest, mock_authorized_at, _mock_started, client, tmp_path, budget, released
):
    mock_classify.return_value = Plan(state=ForkState.RELEASED, remove_labels=["fork ci required"])
    mock_find_latest.return_value = parse_workflow_run(_run(77, sha="sha1", minutes=1))
    mock_authorized_at.return_value = NOW
    labels = [{"name": "fork ci required"}, {"name": "use project ci"}]
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(_pr_node(1, labels={"nodes": labels})),
        {"pr0": {"object": None}},
        _search_result(),
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, **kwargs):
        if path.endswith("/pulls/1"):
            return {"head": {"sha": "sha1"}, "base": {"ref": "main"}, "labels": labels}
        if path.endswith("/actions/runs/77"):
            return {"run_attempt": 1, "status": "completed", "head_sha": "sha1"}
        return {"state": "active"}

    client.rest_get.side_effect = rest_get

    with mock.patch(
        "airflow_breeze.utils.fork_ci_reconcile.compute_plan_write_budget", autospec=True, return_value=budget
    ):
        run_reconcile(
            client,
            CONFIG,
            now=NOW,
            run_url="https://run",
            output_file=tmp_path / "s.json",
            workflows_dir=tmp_path,
        )

    assert client.rerun_run.call_args_list == ([mock.call(1, 77)] if released else [])
    assert (mock.call(1, "fork ci required") in client.remove_label.call_args_list) is released
    client.delete_run.assert_not_called()


@pytest.mark.parametrize(
    ("ci_passed", "expected_writes"),
    [
        pytest.param(None, [STALE], id="writes-the-stale-failure"),
        pytest.param({"state": "FAILURE", "description": STALE[2]}, [], id="already-shows-it"),
    ],
)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.project_ci_authorized_at", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.BypassFinder.find_latest_gated_run", autospec=True)
@mock.patch("airflow_breeze.utils.fork_ci_reconcile.classify", autospec=True)
def test_run_reconcile_writes_the_stale_release_failure_once(
    mock_classify,
    mock_find_latest,
    mock_authorized_at,
    _mock_started,
    up_to_date_in_run_reconcile,
    client,
    tmp_path,
    ci_passed,
    expected_writes,
):
    _, find_cutoff = up_to_date_in_run_reconcile
    find_cutoff.return_value = CUTOFF
    # Over the budget, so the plan keeps `fork ci required` and the next run sees the release again.
    mock_classify.return_value = _flip_to_rebase_plan(state=ForkState.RELEASED, ci_passed=None)
    mock_find_latest.return_value = parse_workflow_run(_run(77, sha="sha1", minutes=1))
    mock_authorized_at.return_value = NOW
    labels = [{"name": "fork ci required"}, {"name": "use project ci"}]
    status = {"ciPassed": ci_passed} if ci_passed else None
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(
            _pr_node(
                1,
                labels={"nodes": labels},
                commits={"nodes": [{"commit": {"oid": "sha1", "status": status}}]},
            )
        ),
        {"pr0": {"object": None}},
        _search_result(),
    ]
    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, **kwargs):
        if path.endswith("/pulls/1"):
            return {"head": {"sha": "sha1"}, "base": {"ref": "main"}, "labels": labels}
        return {"state": "active"}

    client.rest_get.side_effect = rest_get

    with mock.patch(
        "airflow_breeze.utils.fork_ci_reconcile.compute_plan_write_budget", autospec=True, return_value=1
    ):
        run_reconcile(
            client,
            CONFIG,
            now=NOW,
            run_url="https://run",
            output_file=tmp_path / "s.json",
            workflows_dir=tmp_path,
        )

    assert [
        c.args[2:5] for c in client.set_status.call_args_list if c.kwargs.get("context") == "CI passed"
    ] == expected_writes
    client.rerun_run.assert_not_called()


@pytest.mark.parametrize("live_attempt", [1, 2])
def test_run_reconcile_cleans_up_refused_project_ci_run(client, tmp_path, live_attempt):
    permission = "write"
    authorized = True
    live_change = None
    client.graphql.side_effect = [
        _search_result(),
        _search_result(),
        _search_result(
            _pr_node(
                1,
                labels={
                    "nodes": [
                        {"name": "fork ci required"},
                        {"name": "use project ci"},
                    ]
                },
            )
        ),
        {"pr0": {"object": None}},
        _search_result(),
    ]

    client.rest_get_pages.return_value = [{"total_count": 0, "workflow_runs": []}]

    def rest_get(path, **kwargs):
        if path.endswith("/events?per_page=100"):
            return [
                {
                    "id": 1,
                    "event": "labeled",
                    "created_at": "2026-12-07T10:00:00Z",
                    "label": {"name": "use project ci"},
                    "actor": {"login": "label-actor"},
                }
            ]
        if path.endswith("/permission"):
            return {"permission": permission}
        if path.endswith("/pulls/1"):
            return {
                "head": {"sha": "changed-sha" if live_change == "head" else "sha1"},
                "base": {"ref": "changed-base" if live_change == "base" else "main"},
                "labels": ([] if live_change == "label" else [{"name": "use project ci"}]),
            }
        if path.endswith("/actions/runs/77"):
            return {
                "run_attempt": live_attempt,
                "status": "completed",
                "head_sha": "sha1",
            }
        return {"state": "active"}

    client.rest_get.side_effect = rest_get
    client.rerun_run.side_effect = GitHubError("HTTP 410: Gone")

    plan = Plan(
        state=ForkState.RELEASED,
        remove_labels=["fork ci required"],
    )

    with (
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.BypassFinder.find_latest_gated_run",
            autospec=True,
            return_value=(
                mock.Mock(
                    spec=["id", "conclusion", "head_sha", "run_attempt"],
                    id=77,
                    conclusion=None,
                    head_sha="sha1",
                    run_attempt=1,
                )
                if authorized
                else None
            ),
        ) as find_latest,
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.classify",
            autospec=True,
            return_value=plan,
        ),
        mock.patch(
            "airflow_breeze.utils.fork_ci_reconcile.report_project_ci_runs_started",
            autospec=True,
        ),
    ):
        run_reconcile(
            client,
            CONFIG,
            now=NOW,
            run_url="https://run",
            output_file=tmp_path / "s.json",
            workflows_dir=tmp_path,
        )

    find_latest.assert_called_once()
    client.rerun_run.assert_called_once_with(1, 77)
    client.approve_run.assert_not_called()
    client.remove_label.assert_any_call(1, "fork ci required")
    assert plan.rerun_refused

    if live_attempt == 1:
        client.delete_run.assert_called_once_with(1, 77)
    else:
        client.delete_run.assert_not_called()


@pytest.mark.parametrize(
    ("jobs", "conclusion", "expected"),
    [
        pytest.param(GATED_JOBS, None, False, id="gate-only"),
        pytest.param([], None, False, id="jobs-not-yet-listed"),
        pytest.param([_job("Build info", "skipped")], None, False, id="project-job-skipped"),
        pytest.param([_job("Build info", "success")], None, True, id="project-ci-started"),
        pytest.param([], "action_required", False, id="awaiting-approval"),
    ],
)
def test_report_project_ci_runs_started_rechecks_listed_head(client, jobs, conclusion, expected):
    client.graphql.return_value = _search_result(_project_node(1, suites=[_suite(7)]))
    client.rest_get.side_effect = [
        [],
        {"workflow_runs": [_run_json(7, conclusion=conclusion)]},
    ]
    client.get_run_jobs.return_value = jobs

    reported = report_project_ci_runs_started(client, repo=REPO, skip=set())

    if expected:
        assert reported == [1]
        client.set_status.assert_called_once_with(
            1,
            "sha1",
            "success",
            f"https://github.com/{REPO}/actions/runs/7",
            CI_RUN_STARTED_PROJECT_DESCRIPTION,
            context=CI_RUN_STARTED_CONTEXT,
        )
    else:
        assert reported == []
        client.set_status.assert_not_called()

    assert client.rest_get.call_count == 2

    if conclusion == "action_required":
        client.get_run_jobs.assert_not_called()
    else:
        client.get_run_jobs.assert_called_once_with(REPO, 7)


@pytest.mark.parametrize(
    "content",
    [
        None,
        "",
        "{invalid",
        "[]",
        "null",
        '{"invalid": {}}',
        '{"77": []}',
    ],
)
def test_read_retained_runs_ignores_invalid_state(tmp_path, content):
    from airflow_breeze.utils.fork_ci_reconcile import read_retained_runs

    path = tmp_path / "retained-runs.json"
    if content is not None:
        path.write_text(content)

    assert read_retained_runs(path) == {}


def test_retained_runs_state_round_trip(tmp_path):
    from airflow_breeze.utils.fork_ci_reconcile import (
        read_retained_runs,
        write_retained_runs,
    )

    path = tmp_path / "monitor" / "retained-runs.json"
    records = {
        "77": {
            "pr_number": 42,
            "head_sha": "abc123",
            "head_repo": "someone/airflow",
            "head_branch": "my-change",
            "base_ref": "main",
        }
    }

    write_retained_runs(path, records, dry_run=False)

    assert read_retained_runs(path) == records
    assert not path.with_suffix(".tmp").exists()


def test_retained_runs_dry_run_preserves_state(tmp_path):
    from airflow_breeze.utils.fork_ci_reconcile import (
        read_retained_runs,
        write_retained_runs,
    )

    path = tmp_path / "retained-runs.json"
    original = {"77": {"pr_number": 42}}

    write_retained_runs(path, original, dry_run=False)
    write_retained_runs(path, {}, dry_run=True)

    assert read_retained_runs(path) == original


def test_retained_runs_dry_run_does_not_create_state(tmp_path):
    from airflow_breeze.utils.fork_ci_reconcile import write_retained_runs

    path = tmp_path / "monitor" / "retained-runs.json"

    write_retained_runs(path, {}, dry_run=True)

    assert not path.exists()
    assert not path.parent.exists()


def test_retained_runs_without_state_file():
    from airflow_breeze.utils.fork_ci_reconcile import (
        read_retained_runs,
        write_retained_runs,
    )

    assert read_retained_runs(None) == {}
    write_retained_runs(None, {}, dry_run=False)


@pytest.mark.parametrize(
    ("scenario", "should_delete"),
    [
        ("closed", True),
        ("new-head", True),
        ("current-head", False),
        ("rerun", False),
        ("active", False),
        ("held", False),
        ("wrong-sha", False),
        ("wrong-workflow", False),
        ("wrong-repository", False),
        ("wrong-branch", False),
        ("ambiguous-owner", False),
        ("workflow-changed", False),
        ("workflow-unknown", False),
        ("project-jobs", False),
        ("empty-jobs", False),
        ("live-rerun", False),
        ("live-head-changed", False),
        ("api-error", False),
        ("dry-run", False),
        ("unrelated-target", False),
        ("zero-budget", False),
        ("malformed-record", False),
    ],
)
def test_cleanup_retained_runs_safety(client, scenario, should_delete):
    from copy import deepcopy

    from airflow_breeze.utils.fork_ci_reconcile import (
        BypassFinder,
        cleanup_retained_runs,
        parse_workflow_run,
    )

    client.dry_run = scenario == "dry-run"

    raw = _run(77, sha="abc123", minutes=1)
    raw["conclusion"] = "success"
    run = parse_workflow_run(raw)

    records = {
        "77": {
            "pr_number": 42,
            "head_sha": run.head_sha,
            "head_repo": run.head_repo,
            "head_branch": run.head_branch,
            "base_ref": "main",
            "created_at": run.created_at.isoformat(),
        }
    }

    pr = {
        "state": "closed",
        "head": {
            "sha": run.head_sha,
            "ref": run.head_branch,
            "repo": {"full_name": run.head_repo},
        },
        "base": {"ref": "main"},
    }

    if scenario == "new-head":
        pr["state"] = "open"
        pr["head"]["sha"] = "new-sha"
    elif scenario == "current-head":
        pr["state"] = "open"

    live_pr = deepcopy(pr)
    live_raw = deepcopy(raw)
    pulls = [{"number": 42}]

    if scenario == "rerun":
        raw["run_attempt"] = 2
    elif scenario == "active":
        raw["status"] = "in_progress"
    elif scenario == "held":
        raw["conclusion"] = "action_required"
    elif scenario == "wrong-sha":
        raw["head_sha"] = "wrong-sha"
    elif scenario == "wrong-workflow":
        raw["path"] = ".github/workflows/other.yml"
    elif scenario == "wrong-repository":
        raw["head_repository"] = {"full_name": "other/airflow"}
    elif scenario == "wrong-branch":
        raw["head_branch"] = "other-branch"
    elif scenario == "ambiguous-owner":
        pulls.append({"number": 43})
    elif scenario == "live-rerun":
        live_raw["run_attempt"] = 2
    elif scenario == "live-head-changed":
        live_pr["head"]["sha"] = "changed-again"
    elif scenario == "malformed-record":
        records["77"].pop("head_sha")

    pr_reads = iter([pr, live_pr])
    run_reads = iter([raw, live_raw])

    def rest_get(path, **kwargs):
        if scenario == "api-error":
            raise GitHubError("HTTP 503: Service unavailable")
        if path.endswith("/pulls/42"):
            return next(pr_reads)
        if "/pulls?head=" in path:
            return pulls
        if path.endswith("/actions/runs/77"):
            return next(run_reads)
        raise AssertionError(path)

    client.rest_get.side_effect = rest_get

    finder = mock.create_autospec(BypassFinder, instance=True)
    finder._commit_changes_workflows.return_value = {
        "workflow-changed": True,
        "workflow-unknown": None,
    }.get(scenario, False)

    client.get_run_jobs.return_value = (
        [_job("Build info", "success")]
        if scenario == "project-jobs"
        else []
        if scenario == "empty-jobs"
        else GATED_JOBS
    )

    cleanup_retained_runs(
        client,
        finder,
        records,
        repo=REPO,
        now=NOW,
        pull_requests=(43,) if scenario == "unrelated-target" else (),
        budget=0 if scenario == "zero-budget" else 20,
    )

    if should_delete:
        client.delete_run.assert_called_once_with(42, 77)
        assert "77" not in records
    else:
        client.delete_run.assert_not_called()

    if scenario in ("dry-run", "unrelated-target", "zero-budget"):
        client.rest_get.assert_not_called()


@pytest.mark.parametrize(
    ("status_oid", "status_pr", "expected_labelled", "event_kind"),
    [
        ("sha1", 1, [], None),
        ("sha1", 2, [1], None),
        ("old-sha", 1, [1], None),
        ("sha1", 1, [1], "UnlabeledEvent"),
        ("sha1", 1, [1], "BaseRefChangedEvent"),
        ("sha1", 1, [1], "ReopenedEvent"),
        ("sha1", 1, [1], "missing-timeline"),
        ("sha1", 1, [1], "truncated-timeline"),
        ("sha1", 1, [1], "missing-page-info"),
    ],
    ids=[
        "already-released",
        "different-pr",
        "different-head",
        "label-reapplied",
        "base-changed",
        "reopened",
        "missing-timeline",
        "truncated-timeline",
        "missing-page-info",
    ],
)
def test_discover_does_not_repeat_project_ci_release(
    client, status_oid, status_pr, expected_labelled, event_kind
):
    from airflow_breeze.utils.fork_ci_messages import (
        TurnCase,
        status_description,
    )

    config = GateConfig(
        enabled=True,
        enabled_since=datetime(2026, 10, 1, tzinfo=UTC),
    )
    node = _pr_node(
        1,
        labels={"nodes": [{"name": "use project ci"}]},
        commits={
            "nodes": [
                {
                    "commit": {
                        "oid": status_oid,
                        "status": {
                            "forkStatus": {
                                "state": "SUCCESS",
                                "createdAt": "2026-11-15T12:00:00Z",
                                "description": status_description(TurnCase("released")),
                                "targetUrl": f"https://github.com/{REPO}/pull/{status_pr}/checks",
                            }
                        },
                    }
                }
            ]
        },
    )
    if event_kind is not None:
        node["timelineItems"] = {
            "nodes": [
                {
                    "__typename": event_kind,
                    "createdAt": "2026-11-16T12:00:00Z",
                    "label": {"name": "use project ci"},
                }
            ]
        }

    node["timelineItems"]["pageInfo"] = {"hasPreviousPage": False}

    if event_kind == "missing-timeline":
        node.pop("timelineItems")
    elif event_kind == "truncated-timeline":
        node["timelineItems"] = {
            "nodes": [],
            "pageInfo": {"hasPreviousPage": True},
        }
    elif event_kind == "missing-page-info":
        node["timelineItems"] = {"nodes": []}

    client.graphql.side_effect = [
        _search_result(node),
        _search_result(),
    ]
    configs = BaseGateConfigs(
        client,
        repo=REPO,
        default_branch="main",
        default_config=config,
    )
    unknown = []

    with mock.patch(
        "airflow_breeze.utils.fork_ci_reconcile.is_project_ci_rerun_authorized",
        autospec=True,
        return_value=True,
    ) as authorize:
        discovery = discover_by_search(client, configs, repo=REPO, now=NOW, unknown=unknown)

    assert discovery.labelled == expected_labelled
    assert not unknown
    if expected_labelled:
        authorize.assert_called_once_with(
            client, REPO, 1, author_login="someone", author_association="CONTRIBUTOR"
        )
        client.add_labels.assert_called_once_with(1, ["fork ci required"])
    else:
        authorize.assert_not_called()
        client.add_labels.assert_not_called()

    client.approve_run.assert_not_called()
    client.rerun_run.assert_not_called()
    client.remove_label.assert_not_called()

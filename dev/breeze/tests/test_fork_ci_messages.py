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

import re
from dataclasses import replace
from datetime import UTC, datetime

import pytest
import yaml

from airflow_breeze.utils.fork_ci_messages import (
    CI_FILE_PATH_MAX_LENGTH,
    CI_MODIFICATION_MARKER,
    CI_PASSED_REVOKED_DESCRIPTION,
    CONTRIBUTING_URL,
    FOOTER,
    GATED_NOTE_SENTENCE,
    JOB_NAME_MAX_LENGTH,
    JOB_STATUS_CONTEXT_PREFIX,
    MAX_BEHIND_COMMITS,
    MAX_LISTED_CI_FILES,
    MAX_LISTED_FAILED_JOBS,
    OPEN_PR_LIMIT_URL,
    OVERLAP_LISTED,
    STATUS_STATES,
    TARGET_BRANCH_FAILURE_URL,
    TURNS,
    BaseCheck,
    FailedJob,
    JobCounts,
    Marker,
    TurnCase,
    build_ci_file_list,
    cancelled_jobs_status,
    ci_modification_note_comment,
    ci_passed_description,
    failure_notice_comment,
    find_status_state,
    find_turn_case,
    gate_modified_close_comment,
    inactivity_close_comment,
    is_fork_ci_passed_description,
    job_status_context,
    nudge_comment,
    parse_marker,
    rebase_needed_description,
    render_marker,
    split_job_counts,
    state_comment,
    status_description,
    strip_failed_job_list,
    tamper_close_comment,
    workflow_disabled_comment,
)
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH

MARKER = Marker(state="awaiting_push", sha="abc123", since=datetime(2026, 10, 15, 10, 0, tzinfo=UTC))
TURN_PHRASES = ("**Author's turn: ", "**Maintainers' turn: ", "**No action needed: ")
CURRENT_BASE = BaseCheck("d" * 40, 3, merged=True)
OLD_BASE = BaseCheck("d" * 40, MAX_BEHIND_COMMITS, merged=True)


@pytest.mark.parametrize(
    "marker",
    [
        pytest.param(MARKER, id="without-base"),
        pytest.param(replace(MARKER, base=BaseCheck("def456", 12, ("a.py",))), id="base"),
        pytest.param(replace(MARKER, base=BaseCheck("def456", 12, None)), id="base-unchecked"),
        pytest.param(replace(MARKER, base=BaseCheck("def456", 12, merged=True)), id="base-merged"),
        pytest.param(replace(MARKER, jobs="123:SUCCESS"), id="jobs"),
        pytest.param(replace(MARKER, failed_run="123:2"), id="failed-run"),
        pytest.param(replace(MARKER, gate_checked=True), id="gate-checked"),
        pytest.param(replace(MARKER, changes_ci=True), id="changes-ci"),
        pytest.param(replace(MARKER, changes_ci=False), id="no-ci-change"),
        pytest.param(
            replace(
                MARKER,
                changes_ci=True,
                ci_files=(".github/a.yml", "b -->.yml", "c --!>.yml"),
                ci_files_more=4,
            ),
            id="ci-files",
        ),
    ],
)
def test_marker_round_trip(marker):
    assert parse_marker(f"text before\n{render_marker(marker)}\ntext after") == marker


def test_marker_ends_its_html_comment_only_at_its_end():
    rendered = render_marker(replace(MARKER, ci_files=("a -->.yml", "b --!>.yml")))

    assert rendered.endswith(" -->")
    assert ">" not in rendered[: -len(" -->")].removeprefix("<!--")


def test_needs_project_ci_comment_lists_the_ci_files():
    marker = replace(
        MARKER,
        state="needs_project_ci",
        changes_ci=True,
        ci_files=("dev/breeze/`evil`.py", ".github/workflows/ci-amd.yml"),
        ci_files_more=3,
    )

    comment = state_comment(marker, fork="u/airflow", run_url=None)

    assert "- `dev/breeze/?evil?.py`\n- `.github/workflows/ci-amd.yml`\n- and 3 more" in comment
    assert "ci-amd.yml" not in state_comment(replace(marker, ci_files=None), fork="u/airflow", run_url=None)


def test_ci_file_list_cuts_a_long_path_and_keeps_its_file_name():
    long_path = ".github/" + "d/" * 2000 + "ci-amd.yml"

    listed = build_ci_file_list([long_path, ".github/a.yml"])

    first = listed.split("\n")[0]
    assert first == f"- `...{long_path[-(CI_FILE_PATH_MAX_LENGTH - 3) :]}`"
    assert len(first) == CI_FILE_PATH_MAX_LENGTH + 4
    assert listed.endswith("\n- `.github/a.yml`")


def test_marker_without_base_keeps_its_rendering():
    assert "base" not in render_marker(MARKER)
    assert "jobs" not in render_marker(MARKER)


def test_marker_of_an_unmerged_base_keeps_its_rendering():
    assert "merged" not in render_marker(replace(MARKER, base=BaseCheck("def456", 12)))


def test_marker_from_before_the_base_check_has_no_base():
    marker = parse_marker(
        '<!-- fork-ci-gate: {"behind": 3, "sha": "a", "since": "2026-10-15T10:00:00+00:00", "state": "green"} -->'
    )

    assert marker is not None
    assert marker.base is None


def test_marker_with_a_non_boolean_changes_ci_counts_as_not_listed():
    marker = parse_marker(
        '<!-- fork-ci-gate: {"changes_ci": "false", "sha": "a", "since": "2026-10-15T10:00:00+00:00", '
        '"state": "running"} -->'
    )

    assert marker is not None
    assert marker.changes_ci is None


@pytest.mark.parametrize(
    ("base", "current"),
    [
        pytest.param(BaseCheck("d", MAX_BEHIND_COMMITS - 1), True, id="close-no-overlap"),
        pytest.param(BaseCheck("d", MAX_BEHIND_COMMITS), False, id="far-behind"),
        pytest.param(BaseCheck("d", 1, ("a.py",)), False, id="overlap"),
        pytest.param(BaseCheck("d", 1, None), False, id="unchecked"),
        pytest.param(BaseCheck("d", MAX_BEHIND_COMMITS - 1, merged=True), True, id="merged-close"),
        pytest.param(BaseCheck("d", MAX_BEHIND_COMMITS, merged=True), False, id="merged-far-behind"),
        pytest.param(BaseCheck("d", 1, None, merged=True), True, id="merged-overlap-not-checked"),
    ],
)
def test_base_check_is_current(base, current):
    assert base.is_current is current


@pytest.mark.parametrize(
    ("state", "base", "expected", "unexpected"),
    [
        pytest.param(
            "green",
            BaseCheck("d" * 40, 3),
            [
                "`v3-1-test` at [`dddddddddd`](https://github.com/apache/airflow/commit/" + "d" * 40,
                "3 commits",
            ],
            ["git rebase"],
            id="current",
        ),
        pytest.param(
            "green",
            BaseCheck("d", MAX_BEHIND_COMMITS),
            [
                "**Author's turn: rebase and push**",
                "the tested base is 300 commits behind",
                "git rebase upstream/v3-1-test",
            ],
            [],
            id="far-behind",
        ),
        pytest.param(
            "needs_project_ci",
            BaseCheck("d", 4, ("a.py", "b.py")),
            [],
            ["tested this branch", "git rebase"],
            id="needs-project-ci",
        ),
        pytest.param(
            "green",
            BaseCheck("d", 4, tuple(f"f{i:02}.py" for i in range(OVERLAP_LISTED + 2))),
            [f"`f{OVERLAP_LISTED - 1:02}.py` and 2 more."],
            [f"`f{OVERLAP_LISTED:02}.py`"],
            id="overlap-shortened",
        ),
        pytest.param(
            "green",
            BaseCheck("d", 4, None),
            ["the base branch changed too many files since to check", "git rebase upstream/v3-1-test"],
            [],
            id="unchecked",
        ),
        pytest.param(
            "green",
            BaseCheck("d", MAX_BEHIND_COMMITS, None),
            ["the tested base is 300 commits behind"],
            ["changed too many files since to check"],
            id="far-behind-unchecked",
        ),
        pytest.param(
            "green",
            BaseCheck("d" * 40, 3, merged=True),
            [
                "merged with `v3-1-test` at [`dddddddddd`](https://github.com/apache/airflow/commit/"
                + "d" * 40,
                "as project CI would, 3 commits",
            ],
            ["git rebase", "as it is"],
            id="merged",
        ),
        pytest.param(
            "green",
            BaseCheck("d", MAX_BEHIND_COMMITS, merged=True),
            ["merged with", "the tested base is 300 commits behind", "git rebase upstream/v3-1-test"],
            [],
            id="merged-far-behind",
        ),
        pytest.param("failed", BaseCheck("d", MAX_BEHIND_COMMITS), [], ["tested this branch"], id="failed"),
        pytest.param("green", None, [], ["tested this branch"], id="not-compared"),
    ],
)
def test_state_comment_says_which_base_was_tested(state, base, expected, unexpected):
    text = state_comment(
        Marker(state, "a", MARKER.since, base=base), fork="u/airflow", run_url=None, base_ref="v3-1-test"
    )

    assert all(part in text for part in expected)
    assert not any(part in text for part in unexpected)


@pytest.mark.parametrize(
    ("state", "author_draft", "asks_to_mark_ready"),
    [
        pytest.param("green", True, True, id="green-author-draft"),
        pytest.param("needs_project_ci", True, True, id="needs-project-ci-author-draft"),
        pytest.param("green", False, False, id="green-ready"),
        pytest.param("failed", True, False, id="failed-author-draft"),
    ],
)
def test_state_comment_asks_the_author_to_mark_a_green_draft_ready(state, author_draft, asks_to_mark_ready):
    text = state_comment(
        Marker(state, "a", MARKER.since), fork="u/airflow", run_url=None, author_draft=author_draft
    )

    assert ("**Author's turn: mark it ready for review**" in text) is asks_to_mark_ready
    assert ("GitHub refuses to mark a pull request ready while you are at the" in text) is asks_to_mark_ready
    assert ("close or finish one of your other open pull requests first" in text) is asks_to_mark_ready
    assert (OPEN_PR_LIMIT_URL in text) is asks_to_mark_ready
    assert ("A maintainer cannot mark it ready for you either." in text) is asks_to_mark_ready


@pytest.mark.parametrize(
    ("state", "author_draft", "startup_failure", "base", "expected_headline"),
    [
        pytest.param("setup_required", False, False, None, "Author's turn: enable CI in your fork"),
        pytest.param("awaiting_push", False, False, None, "Author's turn: push a new commit"),
        pytest.param("running", False, False, None, "No action needed: CI is running in the fork"),
        pytest.param("failed", False, False, None, "Author's turn: fix the failed jobs"),
        pytest.param("failed", True, False, None, "Author's turn: fix the failed jobs", id="failed-draft"),
        pytest.param(
            "failed", False, True, None, "Author's turn: check your fork's Actions settings", id="startup"
        ),
        pytest.param("green", False, False, CURRENT_BASE, "Maintainers' turn: review"),
        pytest.param("green", False, False, None, "Maintainers' turn: review", id="green-not-compared"),
        pytest.param("green", False, False, OLD_BASE, "Author's turn: rebase and push", id="green-old"),
        pytest.param(
            "green", True, False, CURRENT_BASE, "Author's turn: mark it ready for review", id="green-draft"
        ),
        pytest.param("green", True, False, OLD_BASE, "Author's turn: rebase and push", id="green-draft-old"),
        pytest.param(
            "needs_project_ci", False, False, OLD_BASE, "Maintainers' turn: review and add `use project ci`"
        ),
        pytest.param(
            "needs_project_ci",
            True,
            False,
            CURRENT_BASE,
            "Author's turn: mark it ready for review",
            id="needs_project_ci-draft",
        ),
        pytest.param("released", False, False, None, "No action needed: moved to project CI"),
        pytest.param("ungated", False, False, None, "No action needed: the base branch uses project CI"),
        pytest.param("closed", False, False, None, "Author's turn: enable CI in your fork, then reopen"),
        pytest.param(
            "gate_modified", False, False, None, "Author's turn: remove the change to the fork CI gate"
        ),
        pytest.param(
            "gate_bypassed",
            False,
            False,
            None,
            "Maintainers' turn: check the project CI run that should not have run",
        ),
    ],
)
def test_every_state_comment_opens_with_whose_turn_it_is(
    state, author_draft, startup_failure, base, expected_headline
):
    marker = Marker(state, "abc123", MARKER.since, base=base)

    comment = state_comment(
        marker,
        fork="u/airflow",
        run_url="https://run",
        base_ref="v3-1-test",
        author_draft=author_draft,
        startup_failure=startup_failure,
    )

    paragraphs = comment.split("\n\n")
    assert paragraphs[0] == render_marker(marker)
    assert paragraphs[1] == f"**{expected_headline}**"
    assert paragraphs[2].startswith("**Author:** ")
    assert sum(paragraph.startswith("**Maintainers:** ") for paragraph in paragraphs) == 1
    assert comment.index("**Maintainers:** ") < comment.index("<details><summary>More</summary>")
    assert comment.endswith(f"</details>{FOOTER}")
    case = find_turn_case(state, author_draft=author_draft, startup_failure=startup_failure, base=base)
    description = status_description(case, JobCounts(5))
    assert split_job_counts(description)[0] == expected_headline


def test_ci_passed_asks_for_the_rebase_the_comment_asks_for():
    comment = state_comment(
        Marker("green", "abc123", MARKER.since, base=OLD_BASE), run_url=None, base_ref="v3-1-test"
    )

    description = rebase_needed_description(OLD_BASE)

    assert description == "Author's turn: rebase and push - the tested base is 300 commits behind"
    assert "**Author's turn: rebase and push**" in comment


def test_state_comment_does_not_print_a_missing_fork_into_its_commands():
    with pytest.raises(ValueError, match="need it"):
        state_comment(Marker("setup_required", "a", MARKER.since), run_url=None)


@pytest.mark.parametrize(
    ("failed_run", "fork", "startup_failure", "expected_commands"),
    [
        pytest.param(
            "123:2", "u/airflow", False, ["gh run rerun 123 --failed -R u/airflow"], id="listed-run"
        ),
        pytest.param(None, "u/airflow", False, [], id="jobs-not-read"),
        pytest.param("123:2", "u/airflow", True, [], id="run-did-not-start"),
        pytest.param("123:2", None, False, [], id="fork-unknown"),
    ],
)
def test_failed_state_comment_gives_the_rerun_command(failed_run, fork, startup_failure, expected_commands):
    marker = Marker("failed", "abc123", MARKER.since, failed_run=failed_run)

    comment = state_comment(marker, fork=fork, run_url="https://run", startup_failure=startup_failure)

    assert re.findall(r"^gh run rerun .*$", comment, re.MULTILINE) == expected_commands


@pytest.mark.parametrize(
    ("failed_run", "expected_commands"),
    [
        pytest.param("123:2", ["gh run rerun 123 --failed -R u/airflow"], id="listed-run"),
        pytest.param(None, [], id="jobs-not-read"),
    ],
)
def test_cancelled_run_asks_to_re_run_or_push(failed_run, expected_commands):
    marker = Marker("failed", "abc123", MARKER.since, failed_run=failed_run)

    comment = state_comment(marker, fork="u/airflow", run_url="https://run", cancelled=True)

    case = find_turn_case("failed", cancelled=True)
    assert "**Author's turn: re-run or push**" in comment
    assert "was cancelled before it finished" in comment
    assert "Fix the failures" not in comment
    assert re.findall(r"^gh run rerun .*$", comment, re.MULTILINE) == expected_commands
    assert ("To re-run the cancelled jobs:" in comment) is bool(expected_commands)
    description = status_description(case, JobCounts(3, cancelled=2))
    assert description == "Author's turn: re-run or push (3 jobs passed, 2 cancelled)"
    assert find_status_state("failure", split_job_counts(description)[0]) == "cancelled"


@pytest.mark.parametrize(
    ("run_url", "failed_run", "fork", "expected_commands"),
    [
        pytest.param(
            "https://run", "123:1", "u/airflow", ["gh run rerun 123 --failed -R u/airflow"], id="listed"
        ),
        pytest.param("https://run", None, "u/airflow", [], id="jobs-not-read"),
        pytest.param(None, "123:1", None, [], id="fork-unknown"),
    ],
)
def test_failure_notice_comment(run_url, failed_run, fork, expected_commands):
    comment = failure_notice_comment(
        TurnCase("failed"), sha="abc1234567890", run_url=run_url, failed_run=failed_run, fork=fork
    )

    assert comment.startswith("**Author's turn: fix the failed jobs**")
    assert "`abc1234567`" in comment
    assert ("[The fork run](https://run)" in comment) is bool(run_url)
    assert re.findall(r"^gh run rerun .*$", comment, re.MULTILINE) == expected_commands
    assert comment.endswith(FOOTER)
    assert "<!--" not in comment


def test_failure_notice_comment_for_a_run_that_could_not_start():
    comment = failure_notice_comment(
        TurnCase("startup_failure"),
        sha="abc1234567890",
        run_url="https://run",
        failed_run=None,
        fork="u/airflow",
    )

    assert comment.startswith("**Author's turn: check your fork's Actions settings**")
    assert "could not start in your fork, so no job ran" in comment
    assert "fix the failed jobs" not in comment
    assert "lists the jobs" not in comment
    assert comment.endswith(FOOTER)


@pytest.mark.parametrize("startup_failure", [False, True])
def test_state_comment_links_the_contributor_documentation(startup_failure):
    text = state_comment(
        Marker("failed", "a", MARKER.since),
        fork="u/airflow",
        run_url=None,
        base_ref="v3-4-test",
        startup_failure=startup_failure,
    )

    assert f"How this works: [CI in your fork]({CONTRIBUTING_URL})." in text
    assert CONTRIBUTING_URL.endswith("18_contribution_workflow.rst#ci-in-your-fork")
    assert "08_fork_ci_for_external_contributors" not in text
    assert text.endswith(FOOTER)
    more = text.split("<summary>More</summary>", 1)[1]
    link = (
        f"[When fork CI fails in code you did not change]({TARGET_BRANCH_FAILURE_URL}) shows how to tell "
        "whether a failure comes from `v3-4-test`."
    )
    assert (link in more) is not startup_failure


def test_failed_state_comment_offers_the_rerun_for_a_flaky_test_only():
    marker = Marker("failed", "abc123", MARKER.since, failed_run="123:2")

    comment = state_comment(marker, fork="u/airflow", run_url=None, base_ref="v3-4-test")

    assert (
        "Re-running the failed jobs helps with a flaky test, but not with a failure from `v3-4-test`, "
        "because the re-run tests the same commit of `v3-4-test` again: once `v3-4-test` is fixed, "
        "merge it or rebase on it, and push."
    ) in comment
    assert "To re-run only the failed jobs, for a flaky test:\n\n```bash\ngh run rerun 123" in comment


def test_target_branch_failure_url_matches_the_doc_section_and_the_run_summary():
    title = "When fork CI fails in code you did not change"
    rst = (AIRFLOW_ROOT_PATH / "contributing-docs" / "18_contribution_workflow.rst").read_text()
    workflow = yaml.safe_load((AIRFLOW_ROOT_PATH / ".github" / "workflows" / "ci-amd.yml").read_text())
    summary_step = next(
        step
        for step in workflow["jobs"]["build-info"]["steps"]
        if str(step.get("name", "")).startswith("Test merged with")
    )

    assert f"\n{title}\n{'^' * len(title)}\n" in rst
    assert TARGET_BRANCH_FAILURE_URL.endswith("#" + re.sub(r"[^a-z0-9]+", "-", title.lower()))
    assert summary_step["env"]["FAILURE_DOC_URL"] == TARGET_BRANCH_FAILURE_URL
    assert "(${FAILURE_DOC_URL})" in summary_step["run"]


def test_failed_job_list_is_safe_markdown_and_capped():
    jobs = [
        FailedJob("Tests `evil`\n\n@someone", "https://job/0", "timed_out"),
        *(
            FailedJob(f"Job {i}", f"https://job/{i + 1}", "failure")
            for i in range(MAX_LISTED_FAILED_JOBS + 1)
        ),
    ]

    text = state_comment(
        Marker("failed", "a", MARKER.since), fork="u/airflow", run_url=None, failed_jobs=jobs
    )

    assert "- [`Tests ?evil???@someone`](https://job/0): timed out" in text
    assert "\n@someone" not in text
    assert "- [`Job 0`](https://job/1): failed" in text
    assert "- and 2 more, see the run" in text


def test_failed_jobs_are_listed_only_for_a_failed_state():
    jobs = [FailedJob("Static checks", "https://job/1", "failure")]

    text = state_comment(
        Marker("running", "a", MARKER.since), fork="u/airflow", run_url=None, failed_jobs=jobs
    )

    assert "Static checks" not in text


def test_strip_failed_job_list_leaves_the_comment_without_the_list():
    marker = Marker("failed", "a", MARKER.since)
    jobs = [FailedJob(f"Job {i}", f"https://job/{i}", "failure") for i in range(MAX_LISTED_FAILED_JOBS + 1)]

    listed = state_comment(marker, fork="u/airflow", run_url="https://run", failed_jobs=jobs)

    assert strip_failed_job_list(listed) == state_comment(marker, fork="u/airflow", run_url="https://run")


@pytest.mark.parametrize(
    ("description", "expected"),
    [
        pytest.param("Fork CI passed for this commit", True, id="before-the-base-check"),
        pytest.param(ci_passed_description(BaseCheck("a" * 40, 3), base_ref="main"), True, id="current-base"),
        pytest.param(
            ci_passed_description(BaseCheck("a" * 40, 3, merged=True), base_ref="main"),
            True,
            id="merged-base",
        ),
        pytest.param(rebase_needed_description(BaseCheck("a" * 40, 300)), True, id="rebase-needed"),
        pytest.param(
            "Rebase on main and push: base is 300 commits behind", True, id="rebase-needed-before-the-turn"
        ),
        pytest.param(CI_PASSED_REVOKED_DESCRIPTION, True, id="revoked"),
        pytest.param("Project CI passed for this commit", False, id="project-ci"),
        pytest.param("Author's turn: mark it ready for review", False, id="another-turn"),
        pytest.param(None, False, id="none"),
    ],
)
def test_is_fork_ci_passed_description(description, expected):
    assert is_fork_ci_passed_description(description) is expected


def test_parse_marker_absent():
    assert parse_marker("just a comment") is None


@pytest.mark.parametrize(
    "body",
    [
        pytest.param("<!-- fork-ci-gate: not json -->", id="not-json"),
        pytest.param('<!-- fork-ci-gate: {"state": "green"} -->', id="missing-keys"),
        pytest.param(
            '<!-- fork-ci-gate: {"state": "green", "sha": "a", "since": "never"} -->', id="bad-date"
        ),
    ],
)
def test_parse_marker_malformed(body):
    with pytest.raises(ValueError, match="Malformed fork CI marker"):
        parse_marker(body)


@pytest.mark.parametrize(
    "text",
    [
        pytest.param(nudge_comment(fork="u/airflow"), id="nudge"),
        pytest.param(inactivity_close_comment(days=7, fork="u/airflow"), id="inactivity"),
        pytest.param(tamper_close_comment(run_url="https://x"), id="tamper"),
        pytest.param(
            workflow_disabled_comment(fork="u/airflow", workflow_state="disabled_manually"), id="disabled"
        ),
        pytest.param(gate_modified_close_comment(change="it changes `x`"), id="gate-modified"),
        pytest.param(ci_modification_note_comment(ci_files=["Dockerfile.ci"], gated=True), id="ci-note"),
    ],
)
def test_every_notice_opens_with_whose_turn_it_is_and_ends_with_footer(text):
    first_line = next(part for part in text.split("\n\n") if not part.startswith("<!--"))

    assert first_line.startswith(TURN_PHRASES)
    assert text.endswith(FOOTER)


@pytest.mark.parametrize(
    "text",
    [
        pytest.param(state_comment(Marker("setup_required", "a", MARKER.since), fork="u/fork", run_url=None)),
        pytest.param(inactivity_close_comment(days=7, fork="u/fork")),
        pytest.param(workflow_disabled_comment(fork="u/fork", workflow_state="disabled_manually")),
    ],
)
def test_setup_texts_give_the_exact_command(text):
    assert "gh repo sync u/fork --branch main" in text
    assert "gh workflow enable ci-amd.yml -R u/fork" in text
    assert "Sync your fork's `main` so that it has the current version of the workflow" in text
    assert "`breeze ci audit`" in text


@pytest.mark.parametrize(
    "text",
    [
        pytest.param(
            state_comment(Marker("setup_required", "a", MARKER.since), fork="u/fork", run_url=None),
            id="setup-required",
        ),
        pytest.param(
            state_comment(Marker("awaiting_push", "a", MARKER.since), run_url=None), id="awaiting-push"
        ),
        pytest.param(
            state_comment(
                Marker("failed", "a", MARKER.since), fork="u/fork", run_url=None, startup_failure=True
            ),
            id="startup-failure",
        ),
        pytest.param(state_comment(Marker("ungated", "a", MARKER.since), run_url=None), id="ungated"),
        pytest.param(nudge_comment(fork="u/fork"), id="nudge"),
        pytest.param(inactivity_close_comment(days=7, fork="u/fork"), id="inactivity"),
        pytest.param(
            workflow_disabled_comment(fork="u/fork", workflow_state="disabled_manually"), id="disabled"
        ),
    ],
)
def test_push_texts_give_the_empty_commit_command(text):
    assert re.findall(r"^git .*$", text, re.MULTILINE) == [
        'git commit --allow-empty --only -m "Trigger CI"',
        "git push",
    ]


@pytest.mark.parametrize(
    ("case", "job_counts", "expected"),
    [
        pytest.param(
            TurnCase("green"), JobCounts(130), "Maintainers' turn: review (130 jobs passed)", id="counted"
        ),
        pytest.param(
            TurnCase("running"),
            JobCounts(1),
            "No action needed: CI is running in the fork (1 job passed)",
            id="one-job",
        ),
        pytest.param(
            TurnCase("failed"),
            JobCounts(97, 31),
            "Author's turn: fix the failed jobs (97 jobs passed, 31 cancelled)",
            id="with-cancelled",
        ),
        pytest.param(TurnCase("green"), None, "Maintainers' turn: review", id="not-counted"),
        pytest.param(
            TurnCase("setup_required"),
            JobCounts(3, 1),
            "Author's turn: enable CI in your fork",
            id="state-without-a-run",
        ),
    ],
)
def test_status_description_counts_jobs(case, job_counts, expected):
    assert status_description(case, job_counts) == expected


@pytest.mark.parametrize(
    ("description", "expected"),
    [
        pytest.param(
            "Fork CI passed - see Details (130 jobs passed)", ("Fork CI passed - see Details", JobCounts(130))
        ),
        pytest.param(
            "Fork CI running - see Details (1 job passed)", ("Fork CI running - see Details", JobCounts(1))
        ),
        pytest.param(
            "Fork CI failed - see Details (97 jobs passed, 31 cancelled)",
            ("Fork CI failed - see Details", JobCounts(97, 31)),
        ),
        pytest.param("Fork CI passed - see Details", ("Fork CI passed - see Details", None)),
        pytest.param(
            "Fork CI passed (2 jobs passed) - see Details",
            ("Fork CI passed (2 jobs passed) - see Details", None),
        ),
    ],
)
def test_split_job_counts(description, expected):
    assert split_job_counts(description) == expected


@pytest.mark.parametrize(
    ("cancelled", "expected"),
    [
        pytest.param(31, ("failure", "31 jobs cancelled in the fork - see Details"), id="cancelled"),
        pytest.param(1, ("failure", "1 job cancelled in the fork - see Details"), id="one"),
        pytest.param(0, ("success", "No jobs cancelled in the latest fork run"), id="none"),
    ],
)
def test_cancelled_jobs_status(cancelled, expected):
    assert cancelled_jobs_status(cancelled) == expected


def test_status_descriptions_fit_github_limit():
    base_ref = "providers-cncf-kubernetes/v10-22"
    descriptions = [
        *(status_description(case, JobCounts(99999, 99999)) for case in TURNS if case.state in STATUS_STATES),
        CI_PASSED_REVOKED_DESCRIPTION,
        ci_passed_description(BaseCheck("d" * 40, MAX_BEHIND_COMMITS - 1), base_ref=base_ref),
        ci_passed_description(BaseCheck("d" * 40, MAX_BEHIND_COMMITS - 1, merged=True), base_ref=base_ref),
        *(
            rebase_needed_description(BaseCheck("d" * 40, behind, overlap))
            for behind, overlap in (
                (9999, ()),
                (MAX_BEHIND_COMMITS - 1, ("a",) * 300),
                (MAX_BEHIND_COMMITS - 1, None),
            )
        ),
    ]
    assert all(len(description) < 140 for description in descriptions)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("Static checks", "Static checks"),
        ("a\nb\tc", "a b c"),
        ("x" * (JOB_NAME_MAX_LENGTH + 5), "x" * (JOB_NAME_MAX_LENGTH - 1) + "…"),
    ],
)
def test_job_status_context(name, expected):
    assert job_status_context(name) == f"{JOB_STATUS_CONTEXT_PREFIX}{expected}"


def test_ci_modification_note_lists_the_files():
    paths = [f".github/workflows/w{i}.yml" for i in range(MAX_LISTED_CI_FILES + 2)]
    comment = ci_modification_note_comment(
        ci_files=["dev/breeze/`evil`.py", ".github/a\n\n@someone.yml", *paths], gated=False
    )

    assert comment.startswith(CI_MODIFICATION_MARKER)
    assert comment.endswith(FOOTER)
    assert "- `dev/breeze/?evil?.py`" in comment
    assert "- `.github/a??@someone.yml`" in comment
    assert "\n@someone" not in comment
    assert "- and 4 more" in comment
    assert f"`{paths[-1]}`" not in comment


@pytest.mark.parametrize("gated", [True, False])
def test_ci_modification_note_mentions_fork_execution_only_when_gated(gated):
    comment = ci_modification_note_comment(ci_files=["Dockerfile.ci"], gated=gated)

    assert (GATED_NOTE_SENTENCE in comment) is gated
    assert comment.endswith(FOOTER)


def test_ci_passed_description_names_the_merged_base():
    description = ci_passed_description(BaseCheck("a" * 40, 3, merged=True), base_ref="main")

    assert description == "Fork CI passed; merged with main@aaaaaaaaaa, 3 commits behind"

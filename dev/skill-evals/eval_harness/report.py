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
"""What the eval prints: the results report of each suite and the lines around its runs.

Every function returns text and ``eval.py`` prints it. The report is built from
``Session`` records, which ``read_sessions`` reads from promptfoo's results; it is
the only code that knows promptfoo's results format. Each section of the report
has its own ``build_*_section`` function, so a change to one section is made there.
"""

from __future__ import annotations

import json
import os
import re
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from math import comb
from pathlib import Path
from typing import TYPE_CHECKING

from eval_harness import repo
from eval_harness.guidance import AGENTS_MD_NAME
from eval_harness.hashing import build_eval_command
from eval_harness.subjects import SKILL_LINK_DIRS, SKILLS_DIR, list_files
from eval_harness.suites import CASE_NUMBER_KEY, Case, count_planned_answers

if TYPE_CHECKING:
    from eval_harness.suites import Run, Suite

# Table layout: case number, label (longer ones are cut), one cell per column.
NUMBER_WIDTH = 2
LABEL_WIDTH = 64
CELL_WIDTH = 10


@dataclass(frozen=True)
class Session:
    """What one agent session did, as promptfoo's results report it."""

    case: int
    # The version that answered: the column of the report.
    column: str
    # Why the session produced no answer to grade, such as a usage limit; None when it answered.
    error: str | None
    passed: bool
    # For each metric the case's checks name, whether all of its checks passed.
    metrics: dict[str, bool]
    skills_loaded: frozenset[str]
    # Which of the reported files (``list_reported_files``) the agent read.
    files_read: frozenset[str]
    tool_calls: tuple[str, ...]
    # None when the runtime reports no cost, as Codex does.
    cost: float | None


@dataclass(frozen=True)
class RunOutcome:
    """What one promptfoo run returned: its exit code and its agent sessions."""

    run: Run
    returncode: int
    sessions: list[Session]


@dataclass(frozen=True)
class TableSection:
    """One titled part of the report; all parts share the columns."""

    title: str
    # Each row: the case number (blank under the case's first row), a label and one cell per column.
    rows: list[tuple[str, str, list[str]]]
    note: str | None = None


@dataclass
class Tally:
    """How many of a set of sessions passed, answered, and never answered."""

    passed: int = 0
    answered: int = 0
    errors: int = 0


def shorten(text: str, width: int) -> str:
    """Return ``text`` cut to ``width`` characters, ending in "…" when it was cut."""
    return text if len(text) <= width else text[: width - 1] + "…"


def format_table(sections: list[TableSection], columns: list[str]) -> list[str]:
    """Return the sections as lines, each under its title, with the columns aligned across them.

    The label column is as wide as the widest label, up to LABEL_WIDTH; longer labels are cut.
    """
    width = min(LABEL_WIDTH, max(len(label) for section in sections for _, label, _ in section.rows))
    title_width = 2 + NUMBER_WIDTH + 2 + width
    lines: list[str] = []
    for section in sections:
        if lines:
            lines.append("")
        lines.append(
            section.title.ljust(title_width) + "".join(f"  {column:>{CELL_WIDTH}}" for column in columns)
        )
        for number, label, cells in section.rows:
            lines.append(
                f"  {number:>{NUMBER_WIDTH}}  {shorten(label, width).ljust(width)}"
                + "".join(f"  {cell:>{CELL_WIDTH}}" for cell in cells)
            )
        if section.note:
            lines.append(section.note)
    return lines


def read_sessions(results_file: Path, reported_files: list[str]) -> list[Session]:
    """Return the agent sessions of one promptfoo run, or none if its results can't be read.

    Read while the run's workspaces still exist: a file the agent read through a skill
    link is matched by resolving the link.
    """
    try:
        results = json.loads(results_file.read_text())["results"]["results"]
    except (OSError, KeyError, TypeError, ValueError):
        return []
    sessions = []
    for result in results:
        response = result.get("response") or {}
        metadata = response.get("metadata") or {}
        sessions.append(
            Session(
                case=result["testCase"]["metadata"][CASE_NUMBER_KEY],
                column=result["provider"]["label"],
                error=find_call_error(result),
                passed=bool(result.get("success")),
                metrics=get_metric_results(result),
                skills_loaded=frozenset(find_loaded_skills(result)),
                files_read=frozenset(find_read_files(result, reported_files)),
                tool_calls=tuple(call.get("name", "?") for call in metadata.get("toolCalls") or []),
                cost=response.get("cost"),
            )
        )
    return sessions


def find_call_error(result: dict) -> str | None:
    """Return why a session produced no answer to grade, or None when it answered."""
    response = result.get("response")
    # No response at all: promptfoo failed before calling the agent, such as while
    # rendering the prompt. Its message is then on the result itself.
    if not response:
        return str(result.get("error") or "no response")
    error = response.get("error")
    return str(error) if error else None


def get_metric_results(result: dict) -> dict[str, bool]:
    """Return, for each metric the case's checks name, whether all of its checks passed."""
    metrics: dict[str, bool] = {}
    for check in (result.get("gradingResult") or {}).get("componentResults") or []:
        metric = (check.get("assertion") or {}).get("metric")
        if metric:
            metrics[metric] = metrics.get(metric, True) and bool(check.get("pass"))
    return metrics


def find_loaded_skills(result: dict) -> set[str]:
    """Return the skills the agent loaded, from the skill calls its runtime reported.

    Claude reports every Skill tool call in ``skillCalls``, with failed ones marked
    ``is_error``. Codex reports, from streamed events only, each command that named a
    SKILL.md: in ``skillCalls`` when the whole command exited 0, else in
    ``attemptedSkillCalls``. An attempted read still loaded the skill when the output shows
    the skill's ``name:`` line: agents chain ``git`` after the read, and ``git`` fails in a
    workspace without a repository.
    """
    response = result.get("response") or {}
    metadata = response.get("metadata") or {}
    calls = metadata.get("skillCalls") or []
    loaded = {str(call.get("name")) for call in calls if call.get("name") and not call.get("is_error")}
    commands = get_codex_commands(response)
    for call in metadata.get("attemptedSkillCalls") or []:
        name, path = str(call.get("name")), str(call.get("path"))
        name_line = re.compile(rf"^name: {re.escape(name)}\s*$", re.MULTILINE)
        if any(
            path in str(item.get("command", "")) and name_line.search(str(item.get("aggregated_output", "")))
            for item in commands
        ):
            loaded.add(name)
    return loaded


def get_codex_commands(response: dict) -> list[dict]:
    """Return the shell commands Codex ran, with their output; only its raw response holds them."""
    try:
        items = json.loads(response.get("raw") or "{}").get("items") or []
    except (TypeError, ValueError, AttributeError):
        return []
    return [item for item in items if item.get("type") == "command_execution"]


def list_reported_files(suite: Suite) -> list[str]:
    """Return the tested files whose reads the report shows: all but those that load on their own.

    The root AGENTS.md loads when the session starts, and a SKILL.md with its skill, so
    seeing them says nothing; SKILLS LOADED covers the skill.
    """
    return [
        name
        for name in list_files(repo.REPO_ROOT, suite.subject)
        if name != AGENTS_MD_NAME and Path(name).name != "SKILL.md"
    ]


def is_nested_agents_md(path: str) -> bool:
    return path != AGENTS_MD_NAME and Path(path).name == AGENTS_MD_NAME


def find_read_files(result: dict, paths: list[str]) -> set[str]:
    """Return which of ``paths`` were in the agent's context, from the tool calls its runtime recorded.

    A file counts when the agent opened it. A nested AGENTS.md also counts when Claude
    opened any file in its folder or below: Claude Code then adds it to the context
    without opening it. Codex loads AGENTS.md files only between the project root and
    its working folder, which is the root, so a nested one counts only when opened.
    """
    response = result.get("response") or {}
    # Claude records each Read with its absolute path, which may go through a skill link.
    read = [
        os.path.realpath(str((call.get("input") or {}).get("file_path", "")))
        for call in (response.get("metadata") or {}).get("toolCalls") or []
        if call.get("name") == "Read"
    ]
    commands = [str(item.get("command", "")) for item in get_codex_commands(response)]
    return {
        path
        for path in paths
        if any(text.endswith(f"/{path}") for text in read)
        or any(path in text for text in commands)
        or (is_nested_agents_md(path) and any(f"/{Path(path).parent}/" in text for text in read))
    }


def compute_pass_hat_k(answered: int, passed: int, k: int) -> float:
    """Estimate the chance that k runs all pass, from ``passed`` of ``answered`` runs (τ-bench)."""
    return comb(passed, k) / comb(answered, k)


def compute_pass_at_k(answered: int, passed: int, k: int) -> float:
    """Estimate the chance that at least one of k runs passes (Chen et al. 2021)."""
    return 1 - comb(answered - passed, k) / comb(answered, k)


def compute_column_average(tallies: list[Tally], k: int, estimate: Callable[[int, int, int], float]) -> str:
    """Return ``estimate`` averaged over a column's cases, or "-" if a case has fewer than k answers."""
    if not tallies or any(tally.answered < k for tally in tallies):
        return "-"
    return f"{sum(estimate(t.answered, t.passed, k) for t in tallies) / len(tallies):.2f}"


def tally_sessions(sessions: list[Session]) -> dict[tuple[int, str], Tally]:
    """Return, per case and column, how many sessions passed, answered, and never answered."""
    tallies: dict[tuple[int, str], Tally] = defaultdict(Tally)
    for session in sessions:
        tally = tallies[(session.case, session.column)]
        if session.error:
            tally.errors += 1
        else:
            tally.answered += 1
            tally.passed += session.passed
    return dict(tallies)


def format_count(count: int, tally: Tally | None) -> str:
    """Return a cell of a recorded section: ``count`` out of the answered runs, or "-" if none answered."""
    return f"{count}/{tally.answered}" if tally and tally.answered else "-"


def build_graded_section(
    sessions: list[Session], cases: list[Case], columns: list[str], repeat: int
) -> TableSection:
    """Build RESULTS, the only graded section: per case, the runs that passed the case's checks.

    Under the cases: pass^k for k = 1 and k = ``repeat``, pass@``repeat`` when cases
    are repeated, and one row per metric the checks name. A session that never answered
    shows as "+N err", apart from wrong answers.
    """
    tallies = tally_sessions(sessions)
    rows: list[tuple[str, str, list[str]]] = []
    for case in cases:
        cells = []
        for column in columns:
            tally = tallies.get((case.number, column), Tally())
            cell = f"{tally.passed}/{tally.answered}" if tally.answered or tally.errors else "-"
            cells.append(cell + (f" +{tally.errors} err" if tally.errors else ""))
        rows.append((str(case.number), case.test.get("description") or "", cells))

    def get_column_tallies(column: str) -> list[Tally]:
        return [tally for (_, name), tally in tallies.items() if name == column]

    for k in sorted({1, repeat}):
        rows.append(
            (
                "",
                f"pass^{k}",
                [compute_column_average(get_column_tallies(c), k, compute_pass_hat_k) for c in columns],
            )
        )
    if repeat > 1:
        rows.append(
            (
                "",
                f"pass@{repeat}",
                [compute_column_average(get_column_tallies(c), repeat, compute_pass_at_k) for c in columns],
            )
        )
    metrics: dict[str, dict[str, Tally]] = defaultdict(lambda: defaultdict(Tally))
    for session in sessions:
        if not session.error:
            for metric, passed in session.metrics.items():
                metrics[metric][session.column].passed += passed
                metrics[metric][session.column].answered += 1
    for metric, by_column in sorted(metrics.items()):
        rows.append(
            (
                "",
                f"metric {metric}",
                [
                    f"{by_column[c].passed}/{by_column[c].answered}" if c in by_column else "-"
                    for c in columns
                ],
            )
        )
    return TableSection("RESULTS (runs that passed / runs)", rows)


def build_skills_section(
    sessions: list[Session], cases: list[Case], columns: list[str], suite: Suite, skill_columns: set[str]
) -> TableSection | None:
    """Build SKILLS LOADED: per case, the runs that loaded each skill. Recorded, not graded.

    A skill suite's skill comes first, marked "(tested)", even when nothing loaded it; it
    shows "n/a" in a column without the skill (``skill_columns`` lists those with it).
    Other skills get a row under a case when any of its runs loaded them. An AGENTS.md
    suite shows the section only when some skill loaded.
    """
    tallies = tally_sessions(sessions)
    loads: dict[int, dict[str, dict[str, int]]] = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))
    for session in sessions:
        if not session.error:
            for skill in session.skills_loaded:
                loads[session.case][skill][session.column] += 1
    rows: list[tuple[str, str, list[str]]] = []
    for case in cases:
        skills = sorted(set(loads[case.number]) - {suite.skill})
        if suite.skill:
            skills.insert(0, suite.skill)
        for index, skill in enumerate(skills):
            tested = skill == suite.skill
            rows.append(
                (
                    str(case.number) if index == 0 else "",
                    f"{skill}  (tested)" if tested else skill,
                    [
                        "n/a"
                        if tested and column not in skill_columns
                        else format_count(
                            loads[case.number][skill][column], tallies.get((case.number, column))
                        )
                        for column in columns
                    ],
                )
            )
    if not suite.skill and not rows:
        return None
    has_na = any("n/a" in cells for _, _, cells in rows)
    return TableSection(
        "SKILLS LOADED (runs that loaded the skill / runs)",
        rows,
        "n/a: this column has no such skill to load." if has_na else None,
    )


def build_files_section(
    sessions: list[Session], cases: list[Case], columns: list[str], reported_files: list[str]
) -> TableSection | None:
    """Build FILES READ: per case, the runs that read each reported file. Recorded, not graded.

    Every reported file (``list_reported_files``) is listed under every case, even when
    no run read it. The section is left out when the suite tests no such file.
    """
    if not reported_files:
        return None
    tallies = tally_sessions(sessions)
    reads: dict[tuple[int, str, str], int] = defaultdict(int)
    for session in sessions:
        if not session.error:
            for path in session.files_read:
                reads[(session.case, path, session.column)] += 1
    rows = [
        (
            str(case.number) if index == 0 else "",
            f"{path} (loaded with a file in its folder)" if is_nested_agents_md(path) else path,
            [
                format_count(reads[(case.number, path, column)], tallies.get((case.number, column)))
                for column in columns
            ],
        )
        for case in cases
        for index, path in enumerate(reported_files)
    ]
    return TableSection("FILES READ (runs that read the file / runs)", rows)


def format_totals(sessions: list[Session]) -> list[str]:
    """Return the lines under the tables: sessions and cost, tool calls, and provider errors."""
    counted = f"{len(sessions)} agent session{'' if len(sessions) == 1 else 's'}"
    costs = [session.cost for session in sessions if session.cost is not None]
    # Codex reports no cost, and a total of $0.00 would read as free.
    lines = [
        f"{counted}, total cost ${sum(costs):.2f}" if costs else f"{counted}; the runtime reports no cost"
    ]
    tools: dict[str, int] = defaultdict(int)
    for session in sessions:
        for name in session.tool_calls:
            tools[name] += 1
    if tools:
        lines.append("Tool calls: " + ", ".join(f"{name} {count}" for name, count in sorted(tools.items())))
    errors: dict[str, int] = defaultdict(int)
    for session in sessions:
        if session.error:
            errors[session.error.splitlines()[0][:200]] += 1
    lines += [f"{count} x provider error: {message}" for message, count in errors.items()]
    return lines


def format_report(outcomes: list[RunOutcome], suite: Suite, reported_files: list[str], repeat: int) -> str:
    """Return a suite's results report: RESULTS, SKILLS LOADED and FILES READ, then the totals.

    Rows are cases and columns the versions; every cell counts agent sessions.
    """
    columns = list(dict.fromkeys(version.label for o in outcomes for version in o.run.versions))
    cases = sorted(
        {case.number: case for o in outcomes for case in o.run.cases}.values(), key=lambda c: c.number
    )
    sessions = [session for outcome in outcomes for session in outcome.sessions]
    # A column without the suite's skill, such as the baseline, cannot load it.
    skill_columns = {
        version.label
        for o in outcomes
        for version in o.run.versions
        if f"{SKILLS_DIR}/{suite.skill}/SKILL.md" in version.guidance
    }
    sections = [
        section
        for section in (
            build_graded_section(sessions, cases, columns, repeat),
            build_skills_section(sessions, cases, columns, suite, skill_columns),
            build_files_section(sessions, cases, columns, reported_files),
        )
        if section is not None
    ]
    return "\n".join([*format_table(sections, columns), "", *format_totals(sessions)])


def format_trial_run(promptfoo_args: list[str]) -> str:
    """Say that a run without --update-hash records nothing, and with which promptfoo options it runs."""
    options = f" (options: {' '.join(promptfoo_args)})" if promptfoo_args else ""
    return f"Trial run{options}: the hash will not be updated."


def format_selection(chosen: list[str], others: list[str], selected: str | None, hook: str) -> str:
    """Say which suites run and, when the user named none, why."""
    if selected:
        return f"Running SUITE={selected}: {', '.join(chosen)}"
    if not chosen:
        return (
            "No suite is due a run. For each suite, the files it tests and its cases are unchanged since its\n"
            "last recorded run (last-eval-hash.txt matches):\n"
            f"  {', '.join(others)}\n"
            f"To run a suite anyway: SUITE=<name> (or SUITE=all) {build_eval_command(hook)}"
        )
    lines = [
        "Due a run (the files it tests or its cases changed since its last recorded run):",
        f"  {', '.join(chosen)}",
    ]
    if others:
        lines.append(f"Not due: {', '.join(others)}")
    return "\n".join(lines)


def format_plan(runs: list[Run], repeat: int) -> str:
    """Return the line that says how many agent sessions a suite will start."""
    columns = list(dict.fromkeys(version.label for run in runs for version in run.versions))
    cases = sum(len(run.cases) for run in runs)
    return (
        f"Plan: {cases} cases x {len(columns)} columns ({', '.join(columns)}) x {repeat} repeats"
        f" = {count_planned_answers(runs, repeat)} agent sessions, in {len(runs)} promptfoo runs"
    )


def format_total_plan(plans: list[list[Run]], repeat: int) -> str:
    """Return the line that says how many agent sessions all the suites will start together."""
    sessions = sum(count_planned_answers(runs, repeat) for runs in plans)
    return (
        f"Total: {sessions} agent session{'' if sessions == 1 else 's'}"
        f" in {len(plans)} suite{'' if len(plans) == 1 else 's'}"
    )


def format_suite_header(suite: Suite, runtime: str, model: str | None, runs: list[Run], repeat: int) -> str:
    """Say what a suite tests, which agent answers it, and how many sessions it will start."""
    tested = [name for name in suite.subject if not name.startswith(tuple(f"{d}/" for d in SKILL_LINK_DIRS))]
    links = " (+ the skill's links)" if suite.skill else ""
    return "\n".join(
        [
            f"Suite {suite.name}",
            f"  Tests: {', '.join(tested)}{links}",
            f"  Runtime {runtime}, model {model or 'default'}",
            f"  {format_plan(runs, repeat)}",
        ]
    )


def format_run_line(index: int, total: int, run_plan: Run) -> str:
    """Say which columns one promptfoo run asks, how many cases, and how many file patterns they leave out."""
    return (
        f"  Run {index}/{total}: {', '.join(v.label for v in run_plan.versions)};"
        f" {len(run_plan.cases)} case(s); {len(run_plan.exclude_files)} excluded file pattern(s)"
    )


def format_hash_status(
    *, recorded_in: Path | None, failed_code: int | None, answered: int, planned: int
) -> str:
    """Say whether a run with --update-hash recorded its suite's hash, and if not, why."""
    if recorded_in is not None:
        return f"Recorded eval run in {recorded_in}. Commit it with your change."
    if failed_code is not None:
        return f"promptfoo exited with code {failed_code}, so the hash is not recorded. Fix the error above and rerun."
    return (
        f"{answered} of {planned} planned answers arrived, so the hash is not recorded."
        " Fix the errors above and rerun."
    )


def format_view_command(*, state_dir: Path, promptfoo_version: str) -> str:
    """Say how to browse the runs in promptfoo's viewer."""
    return f"View results: PROMPTFOO_CONFIG_DIR={state_dir} npx promptfoo@{promptfoo_version} view"

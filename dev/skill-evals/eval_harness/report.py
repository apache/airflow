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
"""The text the eval prints around its runs. Each function returns it; ``eval.py`` prints it."""

from __future__ import annotations

from typing import TYPE_CHECKING

from eval_harness.hashing import eval_command

if TYPE_CHECKING:
    from pathlib import Path

    from eval_harness.suites import Run, Suite


def format_selection(chosen: list[str], others: list[str], selected: str | None) -> str:
    """Say which suites run and, when the user named none, why."""
    if selected:
        return f"Running SUITE={selected}: {', '.join(chosen)}"
    if not chosen:
        return (
            "No suite is due a run. For each suite, the files it tests and its cases are unchanged since its\n"
            "last recorded run (last-eval-hash.txt matches):\n"
            f"  {', '.join(others)}\n"
            f"To run a suite anyway: SUITE=<name> (or SUITE=all) {eval_command()}"
        )
    lines = [
        "Due a run (the files it tests or its cases changed since its last recorded run):",
        f"  {', '.join(chosen)}",
    ]
    if others:
        lines.append(f"Not due: {', '.join(others)}")
    return "\n".join(lines)


def format_suite_header(suite: Suite, runtime: str, model: str | None) -> str:
    """Say what a suite tests and which agent answers it."""
    return (
        f"Suite {suite.name}: tests {', '.join(suite.subject)}; runtime {runtime}; model {model or 'default'}"
    )


def format_run_line(index: int, total: int, run_plan: Run) -> str:
    """Say which versions one promptfoo run asks, how many cases, and how many file patterns they leave out."""
    return (
        f"  Run {index}/{total}: {', '.join(v.label for v in run_plan.versions)};"
        f" {len(run_plan.cases)} case(s); {len(run_plan.exclude_files)} excluded file pattern(s)"
    )


def format_hash_status(*, recorded_in: Path | None, partial_run: bool, provider_errors: int) -> str | None:
    """Say whether the run recorded its hash, and if not, why; ``None`` when there is nothing to say.

    A run that promptfoo itself failed gets no line: its own error output says why.
    """
    if recorded_in is not None:
        return f"Recorded eval run in {recorded_in}. Commit it with your change."
    if partial_run:
        return "Partial run (--filter*): hash not recorded; run the full case set to update it."
    if provider_errors:
        return f"{provider_errors} provider error(s): hash not recorded; fix the setup and rerun."
    return None


def format_view_command(*, state_dir: Path, promptfoo_version: str) -> str:
    """Say how to browse the runs in promptfoo's viewer."""
    return f"View results: PROMPTFOO_CONFIG_DIR={state_dir} npx promptfoo@{promptfoo_version} view"

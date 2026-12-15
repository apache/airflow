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
"""The text the eval prints around a run. Each function returns it; ``eval.py`` prints it."""

from __future__ import annotations

from pathlib import Path


def format_run_header(
    *,
    arm_count: int,
    skill_name: str | None,
    runtime: str,
    model: str | None,
    base_branch: str,
    agents_changed: bool,
    skill_changed: bool,
) -> str:
    """Say what the run tests: its arms, runtime and model, and which guidance changed."""
    subject = f"skill '{skill_name}'" if skill_name else "AGENTS.md only"
    changes = [("AGENTS.md", agents_changed, "")]
    if skill_name:
        changes.append(("SKILL.md", skill_changed, f" ({skill_name})"))
    width = max(len(label) for label, _, _ in changes)
    lines = [
        f"Mode: {arm_count} arms, {subject}, runtime: {runtime}, model: {model or 'runtime default'}",
        "",
        f"Changes detected (vs {base_branch}):",
    ]
    lines += [
        f"  {label.ljust(width)} — {'modified' if changed else 'unchanged'}{suffix}"
        for label, changed, suffix in changes
    ]
    return "\n".join(lines)


def format_hash_status(*, recorded_in: Path | None, partial_run: bool, provider_errors: int) -> str | None:
    """Say whether the run recorded its hash, and if not, why; ``None`` when there is nothing to say.

    A run that promptfoo itself failed gets no line: its own error output says why.
    """
    if recorded_in is not None:
        return f"Recorded eval run in {recorded_in} — commit it with your change."
    if partial_run:
        return "Partial run (--filter*) — hash not recorded; run the full case set to update it."
    if provider_errors:
        return f"{provider_errors} provider error(s) — hash not recorded; fix the setup and rerun."
    return None


def format_results_location(*, results_file: Path, state_dir: Path, promptfoo_version: str) -> str:
    """Say where the results report is, and how to browse the run in promptfoo's viewer."""
    return (
        f"Results report: {results_file}\n"
        f"View results: PROMPTFOO_CONFIG_DIR={state_dir} npx promptfoo@{promptfoo_version} view"
    )

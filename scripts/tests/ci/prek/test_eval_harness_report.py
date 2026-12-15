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

from pathlib import Path

import pytest
from eval_harness.report import format_hash_status, format_results_location, format_run_header


def test_format_run_header_for_agents_md():
    header = format_run_header(
        arm_count=3,
        skill_name=None,
        runtime="claude",
        model="claude-sonnet-4-6",
        base_branch="main",
        agents_changed=True,
        skill_changed=False,
    )

    assert header == (
        "Mode: 3 arms, AGENTS.md only, runtime: claude, model: claude-sonnet-4-6\n"
        "\n"
        "Changes detected (vs main):\n"
        "  AGENTS.md — modified"
    )


def test_format_run_header_for_a_skill_aligns_the_changes():
    header = format_run_header(
        arm_count=1,
        skill_name="airflow-pr-draft-summary",
        runtime="codex",
        model=None,
        base_branch="v3-1-test",
        agents_changed=False,
        skill_changed=True,
    )

    assert header == (
        "Mode: 1 arms, skill 'airflow-pr-draft-summary', runtime: codex, model: runtime default\n"
        "\n"
        "Changes detected (vs v3-1-test):\n"
        "  AGENTS.md — unchanged\n"
        "  SKILL.md  — modified (airflow-pr-draft-summary)"
    )


@pytest.mark.parametrize(
    ("recorded_in", "partial_run", "provider_errors", "expected"),
    [
        pytest.param(
            Path("dev/skill-evals/last-eval-hash.txt"),
            False,
            0,
            "Recorded eval run in dev/skill-evals/last-eval-hash.txt — commit it with your change.",
            id="recorded",
        ),
        pytest.param(
            None,
            True,
            2,
            "Partial run (--filter*) — hash not recorded; run the full case set to update it.",
            id="partial-run",
        ),
        pytest.param(
            None,
            False,
            2,
            "2 provider error(s) — hash not recorded; fix the setup and rerun.",
            id="provider-errors",
        ),
        pytest.param(None, False, 0, None, id="promptfoo-failed"),
    ],
)
def test_format_hash_status(recorded_in, partial_run, provider_errors, expected):
    status = format_hash_status(
        recorded_in=recorded_in, partial_run=partial_run, provider_errors=provider_errors
    )

    assert status == expected


def test_format_results_location():
    location = format_results_location(
        results_file=Path("files/skill-evals/results.json"),
        state_dir=Path(".build/promptfoo"),
        promptfoo_version="0.121.17",
    )

    assert location == (
        "Results report: files/skill-evals/results.json\n"
        "View results: PROMPTFOO_CONFIG_DIR=.build/promptfoo npx promptfoo@0.121.17 view"
    )

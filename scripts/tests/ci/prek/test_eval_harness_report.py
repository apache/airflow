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
from eval_harness import guidance, suites
from eval_harness.report import (
    format_hash_status,
    format_run_line,
    format_selection,
    format_suite_header,
    format_view_command,
)


def test_format_selection_names_the_chosen_suites():
    assert format_selection(["airflow-translations/locales/zh-CN"], [], "airflow-translations") == (
        "Running SUITE=airflow-translations: airflow-translations/locales/zh-CN"
    )


def test_format_selection_says_nothing_is_due_and_how_to_run_anyway():
    assert format_selection([], ["agents-md", "demo"], None) == (
        "No suite is due a run. For each suite, the files it tests and its cases are unchanged since its\n"
        "last recorded run (last-eval-hash.txt matches):\n"
        "  agents-md, demo\n"
        "To run a suite anyway: SUITE=<name> (or SUITE=all) prek run run-skill-eval --hook-stage manual --all-files"
    )


def test_format_selection_names_the_due_suites():
    assert format_selection(["demo"], ["agents-md"], None) == (
        "Due a run (the files it tests or its cases changed since its last recorded run):\n"
        "  demo\n"
        "Not due: agents-md"
    )


@pytest.mark.parametrize(
    ("model", "expected"),
    [
        pytest.param(
            "claude-sonnet-4-6",
            "Suite demo: tests .agents/skills/demo; runtime claude; model claude-sonnet-4-6",
            id="model",
        ),
        pytest.param(
            None, "Suite demo: tests .agents/skills/demo; runtime claude; model default", id="default"
        ),
    ],
)
def test_format_suite_header(make_suite, model, expected):
    assert format_suite_header(make_suite("demo", skill="demo"), "claude", model) == expected


def test_format_run_line():
    versions = [guidance.Version("main", {}), guidance.Version("working", {})]
    run_plan = suites.Run(versions, [suites.Case({}), suites.Case({})], ("/docs/a.json", "/docs/b.json"))

    assert (
        format_run_line(2, 3, run_plan) == "  Run 2/3: main, working; 2 case(s); 2 excluded file pattern(s)"
    )


@pytest.mark.parametrize(
    ("recorded_in", "partial_run", "provider_errors", "expected"),
    [
        pytest.param(
            Path("dev/skill-evals/suites/demo/last-eval-hash.txt"),
            False,
            0,
            "Recorded eval run in dev/skill-evals/suites/demo/last-eval-hash.txt. Commit it with your change.",
            id="recorded",
        ),
        pytest.param(
            None,
            True,
            2,
            "Partial run (--filter*): hash not recorded; run the full case set to update it.",
            id="partial-run",
        ),
        pytest.param(
            None,
            False,
            2,
            "2 provider error(s): hash not recorded; fix the setup and rerun.",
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


def test_format_view_command():
    assert format_view_command(state_dir=Path(".build/promptfoo"), promptfoo_version="0.121.17") == (
        "View results: PROMPTFOO_CONFIG_DIR=.build/promptfoo npx promptfoo@0.121.17 view"
    )

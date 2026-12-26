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

import json
from pathlib import Path

import pytest
from eval_harness import guidance, runtimes, suites
from eval_harness.report import (
    RunOutcome,
    compute_pass_at_k,
    compute_pass_hat_k,
    find_call_error,
    find_loaded_skills,
    find_read_files,
    format_hash_status,
    format_plan,
    format_report,
    format_run_line,
    format_selection,
    format_suite_header,
    format_total_plan,
    format_trial_run,
    format_view_command,
    get_metric_results,
    list_reported_files,
    read_sessions,
)

RUNTIME_NAMES = ["claude", "codex"]


def make_result(label, number, success=True, skills=(), reads=(), error=None, cost=0.25, metric=None):
    """A promptfoo result as the Claude provider writes it."""
    calls = [{"name": "Read", "input": {"file_path": f"/ws/{path}"}} for path in reads]
    calls += [{"name": "Skill"} for _ in skills]
    response = (
        {"error": error}
        if error
        else {
            "output": "{}",
            "cost": cost,
            "metadata": {"toolCalls": calls, "skillCalls": [{"name": skill} for skill in skills]},
        }
    )
    checks = [{"assertion": {"metric": "answer"}, "pass": metric}] if metric is not None else []
    return {
        "provider": {"label": label},
        "testCase": {"metadata": {"skill_eval_case": number}},
        "success": success,
        "response": response,
        "gradingResult": {"componentResults": checks},
    }


def read_results(tmp_path, results, reported_files):
    """Write ``results`` as promptfoo's results file and read its sessions back."""
    results_file = tmp_path / "run-1.json"
    results_file.write_text(json.dumps({"results": {"results": results}}))
    return read_sessions(results_file, reported_files)


def test_format_selection_names_the_chosen_suites():
    assert format_selection(
        ["airflow-translations/locales/zh-CN"], [], "airflow-translations", "run-skill-eval"
    ) == ("Running SUITE=airflow-translations: airflow-translations/locales/zh-CN")


@pytest.mark.parametrize("runtime", RUNTIME_NAMES)
def test_format_selection_says_nothing_is_due_and_how_to_run_anyway(runtime):
    hook = runtimes.RUNTIMES[runtime].hook

    assert format_selection([], ["agents-md", "demo"], None, hook) == (
        "No suite is due a run. For each suite, the files it tests and its cases are unchanged since its\n"
        "last recorded run (last-eval-hash.txt matches):\n"
        "  agents-md, demo\n"
        f"To run a suite anyway: SUITE=<name> (or SUITE=all) prek run {hook} --hook-stage manual --all-files"
    )


def test_format_selection_names_the_due_suites():
    assert format_selection(["demo"], ["agents-md"], None, "run-skill-eval") == (
        "Due a run (the files it tests or its cases changed since its last recorded run):\n"
        "  demo\n"
        "Not due: agents-md"
    )


@pytest.mark.parametrize(
    ("promptfoo_args", "expected"),
    [
        pytest.param([], "Trial run: the hash will not be updated.", id="no-options"),
        pytest.param(
            ["--filter-first-n", "1"],
            "Trial run (options: --filter-first-n 1): the hash will not be updated.",
            id="options",
        ),
    ],
)
def test_format_trial_run(promptfoo_args, expected):
    assert format_trial_run(promptfoo_args) == expected


def make_runs():
    versions = [guidance.Version("main", {}), guidance.Version("working", {})]
    return [
        suites.Run(versions, [suites.Case({}, 1), suites.Case({}, 2)], ()),
        suites.Run(versions, [suites.Case({}, 3)], ("x",)),
    ]


def test_format_plan_counts_agent_sessions():
    assert format_plan(make_runs(), 3) == (
        "Plan: 3 cases x 2 columns (main, working) x 3 repeats = 18 agent sessions, in 2 promptfoo runs"
    )


@pytest.mark.parametrize(
    ("plans", "repeat", "expected"),
    [
        ([make_runs(), make_runs()[:1]], 3, "Total: 30 agent sessions in 2 suites"),
        (
            [[suites.Run([guidance.Version("main", {})], [suites.Case({}, 1)], ())]],
            1,
            "Total: 1 agent session in 1 suite",
        ),
    ],
    ids=["several", "one"],
)
def test_format_total_plan_adds_up_the_sessions_of_every_suite(plans, repeat, expected):
    assert format_total_plan(plans, repeat) == expected


@pytest.mark.parametrize(
    ("skill", "model", "tests_line", "runtime_line"),
    [
        pytest.param(
            "demo",
            "claude-sonnet-4-6",
            "  Tests: .agents/skills/demo (+ the skill's links)",
            "  Runtime claude, model claude-sonnet-4-6",
            id="skill-suite",
        ),
        pytest.param(
            None, None, "  Tests: AGENTS.md", "  Runtime claude, model default", id="agents-md-suite"
        ),
    ],
)
def test_format_suite_header(make_suite, skill, model, tests_line, runtime_line):
    suite = make_suite("demo" if skill else "agents-md", skill=skill)
    suite.subject.extend([f".claude/skills/{skill}", f".github/skills/{skill}"] if skill else [])

    assert format_suite_header(suite, "claude", model, make_runs(), 1).splitlines() == [
        f"Suite {suite.name}",
        tests_line,
        runtime_line,
        "  Plan: 3 cases x 2 columns (main, working) x 1 repeats = 6 agent sessions, in 2 promptfoo runs",
    ]


def test_format_run_line():
    versions = [guidance.Version("main", {}), guidance.Version("working", {})]
    run_plan = suites.Run(
        versions, [suites.Case({}, 1), suites.Case({}, 2)], ("/docs/a.json", "/docs/b.json")
    )

    assert (
        format_run_line(2, 3, run_plan) == "  Run 2/3: main, working; 2 case(s); 2 excluded file pattern(s)"
    )


@pytest.mark.parametrize(
    ("recorded_in", "failed_code", "answered", "expected"),
    [
        pytest.param(
            Path("dev/skill-evals/suites/demo/last-eval-hash.txt"),
            None,
            4,
            "Recorded eval run in dev/skill-evals/suites/demo/last-eval-hash.txt. Commit it with your change.",
            id="recorded",
        ),
        pytest.param(
            None,
            1,
            4,
            "promptfoo exited with code 1, so the hash is not recorded. Fix the error above and rerun.",
            id="promptfoo-failed",
        ),
        pytest.param(
            None,
            None,
            3,
            "3 of 4 planned answers arrived, so the hash is not recorded. Fix the errors above and rerun.",
            id="answers-missing",
        ),
    ],
)
def test_format_hash_status(recorded_in, failed_code, answered, expected):
    status = format_hash_status(
        recorded_in=recorded_in, failed_code=failed_code, answered=answered, planned=4
    )

    assert status == expected


def test_format_view_command():
    assert format_view_command(state_dir=Path(".build/promptfoo"), promptfoo_version="0.121.17") == (
        "View results: PROMPTFOO_CONFIG_DIR=.build/promptfoo npx promptfoo@0.121.17 view"
    )


def test_find_loaded_skills_skips_failed_calls():
    result = {"response": {"metadata": {"skillCalls": [{"name": "a"}, {"name": "b", "is_error": True}]}}}

    assert find_loaded_skills(result) == {"a"}


SKILL_TEXT = "---\nname: demo\ndescription: Demo skill.\n---\n\n# Demo\n"


FAILED_READ = (
    "sed -n 1,240p .agents/skills/demo/SKILL.md",
    "sed: can't read .agents/skills/demo/SKILL.md: No such file or directory\n",
)


@pytest.mark.parametrize(
    ("commands", "expected"),
    [
        pytest.param(
            [
                (
                    "sed -n 1,240p .agents/skills/demo/SKILL.md && git diff",
                    SKILL_TEXT + "fatal: not a git repository\n",
                )
            ],
            {"demo"},
            id="read-then-git-failed",
        ),
        pytest.param([FAILED_READ], set(), id="read-failed"),
        pytest.param(
            [
                (
                    "cat .agents/skills/demo/SKILL.md .agents/skills/other/SKILL.md",
                    "---\nname: other\n---\ncat: .agents/skills/demo/SKILL.md: No such file or directory\n",
                )
            ],
            set(),
            id="output-of-another-skill",
        ),
        pytest.param(
            [FAILED_READ, ("grep -h '^name:' .agents/skills/*/SKILL.md", "name: demo\nname: other\n")],
            set(),
            id="name-listed-by-another-command",
        ),
    ],
)
def test_find_loaded_skills_counts_a_codex_read_that_showed_the_skill(commands, expected):
    items = [
        {"type": "command_execution", "command": command, "aggregated_output": output, "exit_code": 1}
        for command, output in commands
    ]
    attempted = [{"name": "demo", "path": ".agents/skills/demo/SKILL.md", "source": "heuristic"}]
    result = {
        "response": {"raw": json.dumps({"items": items}), "metadata": {"attemptedSkillCalls": attempted}}
    }

    assert find_loaded_skills(result) == expected


@pytest.mark.parametrize(
    ("passes", "expected"),
    [
        pytest.param([True, True], True, id="all-passed"),
        pytest.param([False, True], False, id="first-failed"),
        pytest.param([True, False], False, id="last-failed"),
    ],
)
def test_get_metric_results_passes_a_metric_only_when_all_its_checks_pass(passes, expected):
    checks = [{"assertion": {"metric": "answer"}, "pass": passed} for passed in passes]
    checks.append({"assertion": {"type": "is-json"}, "pass": False})

    assert get_metric_results({"gradingResult": {"componentResults": checks}}) == {"answer": expected}


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        pytest.param({"response": {"output": "{}"}}, None, id="answered"),
        pytest.param({"response": {"error": "limit"}}, "limit", id="provider-error"),
        pytest.param({"response": {"error": {"code": 429}}}, "{'code': 429}", id="error-not-text"),
        pytest.param({"error": "bad prompt"}, "bad prompt", id="no-response"),
    ],
)
def test_find_call_error(result, expected):
    assert find_call_error(result) == expected


def test_find_read_files_from_claude_reads_through_a_skill_link(tmp_path):
    (tmp_path / ".agents/skills/demo/locales").mkdir(parents=True)
    (tmp_path / ".agents/skills/demo/locales/xx.md").write_text("rules\n")
    (tmp_path / ".claude/skills").mkdir(parents=True)
    (tmp_path / ".claude/skills/demo").symlink_to("../../.agents/skills/demo")
    (tmp_path / "providers/amazon").mkdir(parents=True)
    reads = [str(tmp_path / ".claude/skills/demo/locales/xx.md"), str(tmp_path / "providers/amazon/hook.py")]
    result = {
        "response": {"metadata": {"toolCalls": [{"name": "Read", "input": {"file_path": p}} for p in reads]}}
    }

    found = find_read_files(
        result, [".agents/skills/demo/locales/xx.md", "providers/AGENTS.md", "dev/AGENTS.md"]
    )

    assert found == {".agents/skills/demo/locales/xx.md", "providers/AGENTS.md"}


def test_find_read_files_from_codex_commands():
    items = [{"type": "command_execution", "command": "sed -n 1,80p providers/AGENTS.md"}]
    result = {"response": {"raw": json.dumps({"items": items})}}

    assert find_read_files(result, ["providers/AGENTS.md", "dev/AGENTS.md"]) == {"providers/AGENTS.md"}


@pytest.mark.parametrize(
    ("answered", "passed", "k", "pass_hat_k", "pass_at_k"),
    [(3, 3, 3, 1.0, 1.0), (3, 2, 2, 1 / 3, 1.0), (3, 1, 2, 0.0, 2 / 3), (3, 0, 1, 0.0, 0.0)],
)
def test_pass_k_estimates(answered, passed, k, pass_hat_k, pass_at_k):
    assert compute_pass_hat_k(answered, passed, k) == pytest.approx(pass_hat_k)
    assert compute_pass_at_k(answered, passed, k) == pytest.approx(pass_at_k)


def test_list_reported_files_leaves_out_what_loads_on_its_own(source_repo, make_suite):
    (source_repo.path / ".agents/skills/demo/locales").mkdir()
    (source_repo.path / ".agents/skills/demo/locales/xx.md").write_text("xx\n")
    suite = suites.load_suite(source_repo.suites / "demo", source_repo.suites, source_repo.sha)

    assert list_reported_files(suite) == [".agents/skills/demo/locales/xx.md", ".agents/skills/demo/run.sh"]
    assert list_reported_files(make_suite()) == []


def test_read_sessions_of_unreadable_results_is_empty(tmp_path):
    (tmp_path / "run-1.json").write_text("not json")

    assert read_sessions(tmp_path / "run-1.json", []) == []
    assert read_sessions(tmp_path / "missing.json", []) == []


def test_format_report_renders_every_section(make_suite, tmp_path):
    skill_md = {".agents/skills/demo/SKILL.md": guidance.GuidanceFile("100644", b"")}
    versions = [
        guidance.Version("main", skill_md),
        guidance.Version("working", skill_md),
        guidance.Version("baseline", {}),
    ]
    long = "A very long description that goes on well past the width of the label column"
    cases = [suites.Case({"description": "Short case"}, 1), suites.Case({"description": long}, 2)]
    reported_files = [".agents/skills/demo/locales/xx.md", "providers/AGENTS.md"]
    results = [
        make_result("main", 1, True, skills=["demo"], reads=["providers/AGENTS.md"], metric=True),
        make_result("main", 1, False, metric=False),
        # Two loads in one run count once.
        make_result(
            "working",
            1,
            True,
            skills=["demo", "demo"],
            reads=[".agents/skills/demo/locales/xx.md"],
            metric=True,
        ),
        make_result("working", 1, True, skills=["demo", "other"], metric=True),
        make_result("baseline", 1, False, metric=False),
        make_result("baseline", 1, error="usage limit reached\nmore detail"),
        make_result("main", 2),
        make_result("main", 2),
        make_result("working", 2, skills=["other"]),
        make_result("working", 2, False),
        make_result("baseline", 2),
        make_result("baseline", 2),
    ]
    outcome = RunOutcome(suites.Run(versions, cases, ()), 0, read_results(tmp_path, results, reported_files))

    text = format_report([outcome], make_suite("demo", skill="demo", cases=cases), reported_files, 2)

    assert text == "\n".join(
        [
            "RESULTS (runs that passed / runs)                                             main     working    baseline",
            "   1  Short case                                                               1/2         2/2  0/1 +1 err",
            "   2  A very long description that goes on well past the width of the…         2/2         1/2         2/2",
            "      pass^1                                                                  0.75        0.75        0.50",
            "      pass^2                                                                  0.50        0.50           -",
            "      pass@2                                                                  1.00        1.00           -",
            "      metric answer                                                            1/2         2/2         0/1",
            "",
            "SKILLS LOADED (runs that loaded the skill / runs)                             main     working    baseline",
            "   1  demo  (tested)                                                           1/2         2/2         n/a",
            "      other                                                                    0/2         1/2         0/1",
            "   2  demo  (tested)                                                           0/2         0/2         n/a",
            "      other                                                                    0/2         1/2         0/2",
            "n/a: this column has no such skill to load.",
            "",
            "FILES READ (runs that read the file / runs)                                   main     working    baseline",
            "   1  .agents/skills/demo/locales/xx.md                                        0/2         1/2         0/1",
            "      providers/AGENTS.md (loaded with a file in its folder)                   1/2         0/2         0/1",
            "   2  .agents/skills/demo/locales/xx.md                                        0/2         0/2         0/2",
            "      providers/AGENTS.md (loaded with a file in its folder)                   0/2         0/2         0/2",
            "",
            "12 agent sessions, total cost $2.75",
            "Tool calls: Read 2, Skill 6",
            "1 x provider error: usage limit reached",
        ]
    )


def test_format_report_gives_no_average_when_a_case_has_no_results(make_suite, tmp_path):
    versions = [guidance.Version("main", {})]
    cases = [suites.Case({"description": "Answered"}, 1), suites.Case({"description": "Lost"}, 2, ("x",))]
    outcomes = [
        RunOutcome(
            suites.Run(versions, cases[:1], ()),
            0,
            read_results(tmp_path, [make_result("main", 1), make_result("main", 1)], []),
        ),
        RunOutcome(suites.Run(versions, cases[1:], ("x",)), 1, []),
    ]

    text = format_report(outcomes, make_suite(cases=cases), [], 2)

    assert [line.split() for line in text.splitlines()[1:6]] == [
        ["1", "Answered", "2/2"],
        ["2", "Lost", "-"],
        ["pass^1", "-"],
        ["pass^2", "-"],
        ["pass@2", "-"],
    ]


@pytest.mark.parametrize(
    ("results", "has_skills_section"),
    [
        pytest.param([make_result("main", 1, cost=None)], False, id="no-skill-loaded"),
        pytest.param([make_result("main", 1, skills=["demo"], cost=None)], True, id="a-skill-loaded"),
    ],
)
def test_format_report_of_an_agents_md_suite(make_suite, tmp_path, results, has_skills_section):
    cases = [suites.Case({"description": "case"}, 1)]
    outcome = RunOutcome(
        suites.Run([guidance.Version("main", {})], cases, ()), 0, read_results(tmp_path, results, [])
    )

    text = format_report([outcome], make_suite(cases=cases), [], 1)

    assert ("SKILLS LOADED" in text) is has_skills_section
    assert "(tested)" not in text
    assert "FILES READ" not in text
    assert "pass^1" in text
    assert "pass@" not in text
    assert "\n1 agent session; the runtime reports no cost" in text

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
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import eval as skill_eval
import pytest
from eval_harness import guidance, repo, suites, workspaces
from eval_harness.exceptions import EvalSetupError


@pytest.mark.parametrize(
    ("environ", "expected"),
    [
        pytest.param({}, {"runtime": "claude", "suite": None, "full": False, "repeat": 1}, id="defaults"),
        pytest.param({"AGENT_RUNTIME": "Codex"}, {"runtime": "codex"}, id="runtime-case-insensitive"),
        pytest.param({"SUITE": "airflow-translations"}, {"suite": "airflow-translations"}, id="suite"),
        pytest.param(
            {"EVAL_FULL": "true", "EVAL_REPEAT": "3"}, {"full": True, "repeat": 3}, id="full-repeat"
        ),
    ],
)
def test_read_options(environ, expected):
    options = skill_eval.read_options(["--filter-first-n", "1"], environ)

    assert {key: getattr(options, key) for key in expected} == expected
    assert options.promptfoo_args == ["--filter-first-n", "1"]
    assert options.update_hash is False


def test_read_options_update_hash_comes_from_the_hook_entry():
    options = skill_eval.read_options(["--update-hash"], {})

    assert options.update_hash is True
    assert options.promptfoo_args == []


@pytest.mark.parametrize(
    ("argv", "environ", "match"),
    [
        pytest.param([], {"AGENT_RUNTIME": "unknown"}, "claude, codex", id="runtime"),
        pytest.param([], {"EVAL_REPEAT": "0"}, "positive integer", id="repeat-zero"),
        pytest.param([], {"EVAL_REPEAT": "two"}, "positive integer", id="repeat-text"),
        pytest.param([], {"SKILL_NAME": "demo"}, "Use SUITE=<name>", id="old-selector"),
        pytest.param(["--full"], {}, "use EVAL_FULL=1", id="old-full-flag"),
        pytest.param(
            ["--update-hash", "--filter-first-n", "1"],
            {},
            "takes no promptfoo options; got --filter-first-n 1",
            id="options-on-a-recorded-run",
        ),
    ],
)
def test_read_options_rejects_unusable_values(argv, environ, match):
    with pytest.raises(EvalSetupError, match=match):
        skill_eval.read_options(argv, environ)


@pytest.fixture
def fake_promptfoo(monkeypatch, source_repo):
    """Replace promptfoo with a stub that records its configs and writes results; git still runs.

    ``outcome.second_run`` shapes the second run's results: a number of answers, or
    "error" for one session that never answered.
    """
    real_run = subprocess.run
    calls = []
    outcome = SimpleNamespace(returncode=0, second_run=1, during_run=None)

    def run(cmd, **kwargs):
        if cmd[0] != "promptfoo":
            return real_run(cmd, **kwargs)
        config = json.loads(Path(cmd[cmd.index("-c") + 1]).read_text())
        calls.append(SimpleNamespace(command=cmd, config=config))
        if outcome.during_run:
            outcome.during_run()
        answer = {
            "provider": {"label": config["providers"][0]["label"]},
            "testCase": config["tests"][0],
            "success": True,
            "response": {"output": "{}"},
        }
        shape = outcome.second_run if len(calls) == 2 else 1
        if shape == "error":
            results = [{**answer, "success": False, "response": {"error": "rate limited"}}]
        else:
            results = [answer] * shape
        Path(cmd[cmd.index("--output") + 1]).write_text(json.dumps({"results": {"results": results}}))
        return SimpleNamespace(returncode=outcome.returncode if len(calls) == 2 else 0)

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(repo, "RESULTS_DIR", source_repo.path / "files" / "skill-evals")
    return SimpleNamespace(calls=calls, outcome=outcome)


def run_demo_suite(source_repo, start_runtime, tmp_path, argv=("--update-hash",)):
    case = source_repo.case
    source_repo.write_cases(
        case + case.replace("case", "hidden") + "  exclude_files: [docs/answer.json]\n", "demo"
    )
    suite = suites.load_suite(source_repo.suites / "demo", source_repo.suites, source_repo.sha)
    runs = suites.plan_runs(suite, guidance.list_versions(suite, source_repo.sha, full=False))
    (tmp_path / "eval").mkdir()
    returncode = skill_eval.run_suite(
        suite,
        runs,
        options=skill_eval.read_options(list(argv), {}),
        runtime=start_runtime("claude"),
        model=None,
        eval_folder=workspaces.EvalFolder(tmp_path / "eval", source_repo.sha),
        env={},
    )
    return suite, returncode


def test_run_suite_runs_each_exclude_group_and_records_the_hash(
    source_repo, start_runtime, fake_promptfoo, tmp_path, capsys
):
    # An edit made while the agents work was not run, so the hash from before it is recorded.
    skill = source_repo.path / ".agents/skills/demo/SKILL.md"
    fake_promptfoo.outcome.during_run = lambda: skill.write_text("edited during the run\n")

    suite, returncode = run_demo_suite(source_repo, start_runtime, tmp_path)

    assert returncode == 0
    assert [[t["description"] for t in call.config["tests"]] for call in fake_promptfoo.calls] == [
        ["case"],
        ["hidden"],
    ]
    first, second = (
        Path(call.config["providers"][0]["config"]["working_dir"]) for call in fake_promptfoo.calls
    )
    assert (first / "docs/answer.json").exists()
    assert not (second / "docs/answer.json").exists()
    assert "assert" not in fake_promptfoo.calls[0].config["defaultTest"]
    assert (suite.directory / "last-eval-hash.txt").read_text().endswith(f"\n{suite.content_hash}\n")
    out = capsys.readouterr().out
    assert "  Plan: 2 cases x 1 columns (main) x 1 repeats = 2 agent sessions, in 2 promptfoo runs\n" in out
    assert "RESULTS (runs that passed / runs)" in out


@pytest.mark.parametrize(
    ("returncode", "results", "argv", "message"),
    [
        pytest.param(1, 1, ("--update-hash",), "promptfoo exited with code 1", id="promptfoo-failed"),
        pytest.param(0, "error", ("--update-hash",), "1 of 2 planned answers arrived", id="provider-error"),
        pytest.param(0, 0, ("--update-hash",), "1 of 2 planned answers arrived", id="missing-answer"),
        pytest.param(0, 2, ("--update-hash",), "3 of 2 planned answers arrived", id="extra-answer"),
        pytest.param(0, 1, (), None, id="trial-run"),
    ],
)
def test_run_suite_records_no_hash_for_an_incomplete_run(
    source_repo, start_runtime, fake_promptfoo, tmp_path, capsys, returncode, results, argv, message
):
    fake_promptfoo.outcome.returncode = returncode
    # Only the second run is affected, so the first one answers in full.
    fake_promptfoo.outcome.second_run = results

    suite, _ = run_demo_suite(source_repo, start_runtime, tmp_path, argv)

    assert not (suite.directory / "last-eval-hash.txt").exists()
    out = capsys.readouterr().out
    assert "Recorded eval run" not in out
    if message:
        assert message in out


def prepare_run_eval(monkeypatch, source_repo, tmp_path, *, suite, full):
    """Set up the environment for a trial ``main()`` run against the fake promptfoo."""
    for name in ("AGENT_RUNTIME", "MODEL", "EVAL_REPEAT", "SKILL_NAME", "SKILL_EVAL_CLAUDE_TOKEN_FILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("EVAL_FULL", "1" if full else "")
    monkeypatch.setenv("SUITE", suite)
    monkeypatch.setattr(sys, "argv", ["eval.py"])
    monkeypatch.setattr(repo, "BUILD_DIR", tmp_path / "build")
    monkeypatch.setattr(skill_eval, "PROMPTFOO_STATE_DIR", source_repo.path / ".build/promptfoo")
    (tmp_path / "node_modules").mkdir()
    monkeypatch.setattr(skill_eval, "find_sdk_modules", lambda runtime: tmp_path / "node_modules")


@pytest.mark.parametrize(
    ("suite", "total_line"),
    [("demo", "Total: 1 agent session in 1 suite"), ("all", "Total: 2 agent sessions in 2 suites")],
    ids=["one-suite", "all-suites"],
)
def test_run_eval_says_the_total_sessions_before_any_suite_starts(
    monkeypatch, source_repo, fake_promptfoo, tmp_path, capsys, suite, total_line
):
    prepare_run_eval(monkeypatch, source_repo, tmp_path, suite=suite, full=False)

    assert skill_eval.main() == 0

    lines = capsys.readouterr().out.splitlines()
    assert lines.index(total_line) < next(i for i, line in enumerate(lines) if line.startswith("Suite "))


def test_run_eval_asks_a_full_run_of_a_skill_suite_without_the_skill_in_the_baseline(
    monkeypatch, source_repo, fake_promptfoo, tmp_path, capsys
):
    prepare_run_eval(monkeypatch, source_repo, tmp_path, suite="demo", full=True)
    has_skill = {}

    def record_workspaces():
        for provider in fake_promptfoo.calls[-1].config["providers"]:
            workspace = Path(provider["config"]["working_dir"])
            has_skill[provider["label"]] = (workspace / ".agents/skills/demo/SKILL.md").exists()

    fake_promptfoo.outcome.during_run = record_workspaces

    assert skill_eval.main() == 0

    assert has_skill == {"main": True, "baseline": False}
    assert "Trial run: the hash will not be updated." in capsys.readouterr().out.splitlines()

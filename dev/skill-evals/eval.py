#!/usr/bin/env python3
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
# /// script
# requires-python = ">=3.10"
# dependencies = [
#     "pyyaml>=6.0.3",
# ]
# ///
"""Evals for AGENTS.md and agent skills.

Coding agents follow AGENTS.md and agent skills when they work on Airflow, so a
change to these files changes what every contributor's agent does. This script
tests them like code. Each suite under ``suites/`` holds cases, usually taken from
PR reviews, with the answer a reviewer expects. Every case is a real agent session
in a workspace: a copy of the repository's files on ``main`` with one version of
the guidance.

Run it after you change AGENTS.md or a skill that a suite tests. It asks each case
with the guidance on ``main`` and with your changed guidance, and with no guidance
at all when ``EVAL_FULL=1``. README.md explains how to run it and how to read the
results.

Terms used here and in ``eval_harness``:

- guidance: what agents read for instructions: every AGENTS.md, the skills and the
  skill links (see ``eval_harness.guidance``).
- version: one complete set of guidance (``main``, ``working`` or ``baseline``),
  given to one workspace; each version is a column of the report.
- subject: the files a suite tests, named by the suite's folder (see
  ``eval_harness.subjects``).

Usage:
    prek run run-skill-eval --hook-stage manual --all-files
    prek run run-skill-eval-codex --hook-stage manual --all-files

Authentication: Claude Code session (claude /login), ANTHROPIC_API_KEY,
or a Codex CLI session (codex login), depending on the selected runtime.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from eval_harness import repo, subjects
from eval_harness.exceptions import EvalSetupError
from eval_harness.guidance import find_ignored_skill_entries, list_versions
from eval_harness.hashing import HASH_FILE_NAME, write_recorded_hash
from eval_harness.promptfoo import (
    PROMPTFOO_STATE_DIR,
    PROMPTFOO_VERSION,
    build_promptfoo_command,
    build_promptfoo_config,
    combine_returncodes,
    find_sdk_modules,
)
from eval_harness.repo import resolve_base_commit
from eval_harness.report import (
    RunOutcome,
    format_hash_status,
    format_report,
    format_run_line,
    format_selection,
    format_suite_header,
    format_total_plan,
    format_trial_run,
    format_view_command,
    list_reported_files,
    read_sessions,
)
from eval_harness.runtimes import RUNTIMES, Runtime, read_claude_token_env
from eval_harness.suites import Run, Suite, count_planned_answers, load_suite, plan_runs, select_suites
from eval_harness.workspaces import EvalFolder, create_workspace, slugify

# Only the hook entries pass it, so a run started any other way is a trial that records nothing.
UPDATE_HASH_FLAG = "--update-hash"


@dataclass(frozen=True)
class Options:
    """How to run the eval. ``prek run`` cannot forward arguments, so most come from the environment."""

    runtime: str
    model: str | None
    suite: str | None
    full: bool
    repeat: int
    # Record the hash of each suite whose run completes; only the hook entries set it.
    update_hash: bool
    promptfoo_args: list[str]


def read_options(argv: list[str], environ: Mapping[str, str]) -> Options:
    """Read and check every option; raise EvalSetupError for an unusable value.

    There is no filter option on purpose: a lingering export must not be able to
    change which cases a recorded hash claims were run.
    """
    if environ.get("SKILL_NAME"):
        raise EvalSetupError(
            "SKILL_NAME is gone because a suite's folder names what it tests. Use SUITE=<name>."
        )
    runtime = environ.get("AGENT_RUNTIME", "claude").lower()
    if runtime not in RUNTIMES:
        raise EvalSetupError(f"AGENT_RUNTIME must be one of: {', '.join(RUNTIMES)}; got {runtime!r}")
    repeat = environ.get("EVAL_REPEAT", "1")
    if not repeat.isdigit() or int(repeat) < 1:
        raise EvalSetupError(f"EVAL_REPEAT must be a positive integer, got {repeat!r}")
    if "--full" in argv:
        raise EvalSetupError("--full is gone; use EVAL_FULL=1.")
    promptfoo_args = [arg for arg in argv if arg != UPDATE_HASH_FLAG]
    update_hash = UPDATE_HASH_FLAG in argv
    if update_hash and promptfoo_args:
        raise EvalSetupError(
            f"{UPDATE_HASH_FLAG} records a run of whole suites, so it takes no promptfoo options;"
            f" got {' '.join(promptfoo_args)}. Run without {UPDATE_HASH_FLAG} for a trial run."
        )
    return Options(
        runtime=runtime,
        model=environ.get("MODEL") or None,
        suite=environ.get("SUITE") or None,
        full=environ.get("EVAL_FULL", "").lower() in ("1", "true"),
        repeat=int(repeat),
        update_hash=update_hash,
        promptfoo_args=promptfoo_args,
    )


def run_suite(
    suite: Suite,
    runs: list[Run],
    *,
    options: Options,
    runtime: Runtime,
    model: str | None,
    eval_folder: EvalFolder,
    env: dict[str, str],
) -> int:
    """Run the planned promptfoo invocations of ``suite`` and print its report; with --update-hash, record its hash."""
    reported_files = list_reported_files(suite)
    results_dir = repo.RESULTS_DIR / suite.name
    results_dir.mkdir(parents=True, exist_ok=True)
    for stale in results_dir.glob("run-*.json"):
        stale.unlink()
    promptfoo_args = [
        *options.promptfoo_args,
        *(["--repeat", str(options.repeat)] if options.repeat > 1 else []),
    ]

    print(format_suite_header(suite, runtime.name, model, runs, options.repeat), flush=True)
    outcomes = []
    for index, run_plan in enumerate(runs, start=1):
        print(format_run_line(index, len(runs), run_plan), flush=True)
        prefix = f"{slugify(suite.name)}-{index}"
        base = eval_folder.get_base(run_plan.exclude_files)
        providers = [
            runtime.build_provider(
                version.label,
                create_workspace(
                    eval_folder.root / f"{prefix}-{slugify(version.label)}", base, version.guidance
                ),
                suite,
                model,
            )
            for version in run_plan.versions
        ]
        config_path = eval_folder.root / f"{prefix}-promptfooconfig.json"
        config_path.write_text(json.dumps(build_promptfoo_config(run_plan, providers), indent=2))
        results_file = results_dir / f"run-{index}.json"
        result = subprocess.run(
            build_promptfoo_command(config_path, results_file, promptfoo_args), check=False, env=env
        )
        outcomes.append(RunOutcome(run_plan, result.returncode, read_sessions(results_file, reported_files)))

    print()
    print(format_report(outcomes, suite, reported_files, options.repeat))
    print(f"Results: {results_dir.relative_to(repo.REPO_ROOT)}/")
    if options.update_hash:
        print(record_hash_if_complete(suite, outcomes, options.repeat))
    return combine_returncodes([outcome.returncode for outcome in outcomes])


def record_hash_if_complete(suite: Suite, outcomes: list[RunOutcome], repeat: int) -> str:
    """Record the suite's hash only if every planned case got an answer from every version; say which.

    Right and wrong answers both count: the hash marks that the suite was run on this
    content, not that it passed. A run with fewer or more answers than planned (such
    as after provider errors) or one where promptfoo itself failed records nothing.
    """
    planned = count_planned_answers([outcome.run for outcome in outcomes], repeat)
    answered = sum(1 for outcome in outcomes for session in outcome.sessions if not session.error)
    # promptfoo exits 100 when checks failed, which still completes the run.
    failed = [outcome.returncode for outcome in outcomes if outcome.returncode not in (0, 100)]
    hash_file = suite.directory / HASH_FILE_NAME
    recorded = not failed and answered == planned
    if recorded:
        write_recorded_hash(suite.content_hash, hash_file)
    return format_hash_status(
        recorded_in=hash_file.relative_to(repo.REPO_ROOT) if recorded else None,
        failed_code=failed[0] if failed else None,
        answered=answered,
        planned=planned,
    )


def run_eval() -> int:
    options = read_options(sys.argv[1:], os.environ)
    branch, base_sha = resolve_base_commit()
    if branch != "main":
        print(f"Warning: 'main' not found, using current branch '{branch}' as base")
    suites_dir = subjects.SUITES_DIR
    suite_dirs, others = select_suites(suites_dir, options.suite)
    suites = [load_suite(d, suites_dir, base_sha) for d in suite_dirs]
    if not options.update_hash:
        print(format_trial_run(options.promptfoo_args))
    print(format_selection([s.name for s in suites], others, options.suite, RUNTIMES[options.runtime].hook))
    if not suites:
        return 0
    # Every suite is planned, and so reads its guidance, before any agent is called.
    plans = [(suite, plan_runs(suite, list_versions(suite, base_sha, options.full))) for suite in suites]
    print(format_total_plan([runs for _, runs in plans], options.repeat))
    runtime = RUNTIMES[options.runtime]()
    sdk_modules = find_sdk_modules(runtime)
    env = {
        **os.environ,
        "PROMPTFOO_CONFIG_DIR": str(PROMPTFOO_STATE_DIR),
        **read_claude_token_env(runtime.name),
    }
    if ignored := find_ignored_skill_entries():
        print(
            f"Warning: no working version gets {', '.join(ignored)}: .gitignore ignores them, so a commit"
            " would leave them out too. The check-agent-skills hook says what to add to .gitignore."
        )

    model = options.model or runtime.default_model
    PROMPTFOO_STATE_DIR.mkdir(parents=True, exist_ok=True)
    # In the system temp folder, never inside the checkout: Claude loads AGENTS.md from a
    # workspace's parent folders, so a workspace under the checkout would see its AGENTS.md.
    eval_folder = EvalFolder(Path(tempfile.mkdtemp()), base_sha)
    try:
        # promptfoo resolves the selected agent SDK from the config directory.
        (eval_folder.root / "node_modules").symlink_to(sdk_modules)
        runtime.start(sdk_modules)
        print(f"Comparing with {branch} ({base_sha[:10]})")
        returncodes = [
            run_suite(
                suite, runs, options=options, runtime=runtime, model=model, eval_folder=eval_folder, env=env
            )
            for suite, runs in plans
        ]
    finally:
        shutil.rmtree(eval_folder.root, ignore_errors=True)
        runtime.stop()

    print(
        format_view_command(
            state_dir=PROMPTFOO_STATE_DIR.relative_to(repo.REPO_ROOT), promptfoo_version=PROMPTFOO_VERSION
        )
    )
    return combine_returncodes(returncodes)


def report_error(message: str) -> int:
    """Print an error for the user and return the exit code for it."""
    # Flushed first so the error follows the progress lines when both streams go to one pipe.
    sys.stdout.flush()
    print(f"Error: {message}", file=sys.stderr)
    return 1


def main() -> int:
    try:
        return run_eval()
    except EvalSetupError as error:
        return report_error(str(error))


if __name__ == "__main__":
    raise SystemExit(main())

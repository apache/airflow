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
# requires-python = ">=3.9"
# ///
"""Airflow skill-eval harness.

Test whether AGENTS.md guidance affects agent decisions by comparing
arms with and without the guidance. Each arm is a workspace: a copy of
the repository's files at the base branch, with one version of the
guidance, so the agent sees actual source files. The agent works in it
apart from the user's own agent setup and from anything that holds the
expected answers (the eval cases, git history, earlier runs).

Usage:
    prek run run-skill-eval --hook-stage manual --all-files
    prek run run-skill-eval-codex --hook-stage manual --all-files

Env knobs: AGENT_RUNTIME (set by the Codex hook), MODEL, SKILL_NAME, EVAL_REPEAT,
EVAL_FULL (baseline arm), SKILL_EVAL_CLAUDE_TOKEN_FILE (Claude token for the eval only).
Promptfoo flags like --filter* are argv-only — wire them as fixed entry
args on a hook variant when needed.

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
from pathlib import Path

from eval_harness import repo
from eval_harness.exceptions import EvalSetupError
from eval_harness.hashing import compute_guidance_hash, compute_skill_hash, write_recorded_hash
from eval_harness.promptfoo import (
    PROMPTFOO_STATE_DIR,
    PROMPTFOO_VERSION,
    build_promptfoo_command,
    count_provider_errors,
    find_sdk_modules,
)
from eval_harness.repo import git_show_file, resolve_base_branch, run
from eval_harness.report import format_hash_status, format_results_location, format_run_header
from eval_harness.runtimes import OUTPUT_FORMAT, RUNTIMES, get_runtime, read_claude_token_env
from eval_harness.workspaces import create_arm, prepare_base

SCRIPT_DIR = Path(__file__).resolve().parent
AGENTS_SRC = repo.REPO_ROOT / "AGENTS.md"
CASES_DIR = SCRIPT_DIR / "cases"
HASH_FILE = SCRIPT_DIR / "last-eval-hash.txt"


# One suite per skill: cases/*.yaml, the output-schema.json its answers follow, and
# the last-eval-hash.txt a SKILL_NAME run records.
SKILL_EVALS_DIR = SCRIPT_DIR / "skills"
RESULTS_FILE = repo.REPO_ROOT / "files" / "skill-evals" / "results.json"


def run_eval() -> int:
    runtime = RUNTIMES[get_runtime()]()
    sdk_modules = find_sdk_modules(runtime)

    model = os.environ.get("MODEL") or runtime.default_model
    skill_name = os.environ.get("SKILL_NAME")
    skill_src = None
    if skill_name:
        skill_src = repo.REPO_ROOT / ".agents" / "skills" / skill_name / "SKILL.md"
        if not skill_src.is_file():
            raise EvalSetupError(f"{skill_src} not found")

    # A skill with its own suite runs only that suite's cases, against its own output
    # schema, and records its own hash. Without one, SKILL_NAME runs the AGENTS.md cases.
    skill_suite = SKILL_EVALS_DIR / skill_name if skill_name else None
    if skill_suite is not None and not (skill_suite / "cases").is_dir():
        skill_suite = None
    output_format = OUTPUT_FORMAT
    cases_glob = f"{CASES_DIR}/*.yaml"
    hash_file = HASH_FILE
    if skill_suite is not None:
        schema_file = skill_suite / "output-schema.json"
        if not schema_file.is_file():
            raise EvalSetupError(f"{schema_file} not found — every skill suite needs one")
        output_format = {"type": "json_schema", "schema": json.loads(schema_file.read_text())}
        cases_glob = f"{skill_suite}/cases/*.yaml"
        hash_file = skill_suite / "last-eval-hash.txt"

    # Parse flags — argv (hook entry args) plus single-value env knobs,
    # since `prek run` can't forward arguments. No filter knob on purpose:
    # a lingering export must not be able to change what the proof claims.
    full_mode = "--full" in sys.argv or os.environ.get("EVAL_FULL", "").lower() in ("1", "true")
    promptfoo_args = [a for a in sys.argv[1:] if a != "--full"]
    repeat = os.environ.get("EVAL_REPEAT")
    if repeat:
        if not repeat.isdigit() or int(repeat) < 1:
            raise EvalSetupError(f"EVAL_REPEAT must be a positive integer, got {repeat!r}")
        promptfoo_args += ["--repeat", repeat]

    if full_mode and skill_name:
        raise EvalSetupError(
            "EVAL_FULL/--full cannot be combined with SKILL_NAME — the baseline"
            " arm has no skill, so the 'skill-used' assertion would always fail on it."
        )

    base_branch = resolve_base_branch()
    if base_branch != "main":
        print(f"Warning: 'main' not found, using current branch '{base_branch}' as base")

    # Hash before building arms so edits made mid-run aren't recorded as tested.
    if skill_suite is not None and skill_src is not None:
        guidance_hash = compute_skill_hash(skill_src, skill_suite)
    else:
        guidance_hash = compute_guidance_hash(AGENTS_SRC, CASES_DIR)

    # Temp dir for config and arms. In the system temp folder, never inside the checkout:
    # Claude loads AGENTS.md from an arm's parent folders, so an arm under the checkout
    # would also see the checkout's AGENTS.md.
    work_dir = Path(tempfile.mkdtemp())

    try:
        # promptfoo resolves the selected agent SDK from the config directory
        (work_dir / "node_modules").symlink_to(sdk_modules)
        runtime.start(sdk_modules)

        # Extract main-branch AGENTS.md
        main_agents = work_dir / "main-agents.md"
        if not git_show_file(base_branch, "AGENTS.md", main_agents):
            shutil.copy2(AGENTS_SRC, main_agents)
            print(f"Warning: AGENTS.md not found on {base_branch} — main arm uses working tree copy")

        main_skill = None
        if skill_name and skill_src:
            main_skill = work_dir / "main-skill.md"
            skill_git_path = f".agents/skills/{skill_name}/SKILL.md"
            if not git_show_file(base_branch, skill_git_path, main_skill):
                shutil.copy2(skill_src, main_skill)
                print(f"Warning: SKILL.md not found on {base_branch} — main arm uses working tree copy")

        # Detect changes to decide which arms to build
        agents_changed = run(["diff", "-q", str(main_agents), str(AGENTS_SRC)]).returncode != 0
        skill_changed = False
        if skill_name and main_skill and skill_src:
            skill_changed = run(["diff", "-q", str(main_skill), str(skill_src)]).returncode != 0
        need_working = agents_changed or skill_changed

        print("Assembling arms ...")
        base_sha = run(
            ["git", "-C", str(repo.REPO_ROOT), "rev-parse", "--verify", base_branch]
        ).stdout.strip()
        base_dir = prepare_base(base_sha, work_dir / "base", skill_name)

        arm_main = create_arm(work_dir, "main", base_dir, main_agents, skill_name, main_skill)

        arm_working = None
        if need_working:
            arm_working = create_arm(work_dir, "working", base_dir, AGENTS_SRC, skill_name, skill_src)
        else:
            print("  AGENTS.md unchanged — skipping working arm")

        arm_baseline = None
        if full_mode:
            arm_baseline = create_arm(work_dir, "baseline", base_dir, None)

        # Generate config (JSON — valid promptfoo config, keeps the script stdlib-only)
        def provider(label: str, arm: Path, selected_skill: str | None = None) -> dict:
            return runtime.build_provider(label, arm, model, selected_skill, output_format=output_format)

        providers = [provider("main", arm_main, skill_name)]
        if arm_working:
            providers.append(provider("working", arm_working, skill_name))
        if full_mode and arm_baseline:
            providers.append(provider("baseline", arm_baseline))

        default_test: dict = {"options": {"disableVarExpansion": True}}
        if skill_name:
            default_test["assert"] = [{"type": "skill-used", "value": skill_name}]

        config = {
            "prompts": ["{{request}}"],
            "providers": providers,
            "defaultTest": default_test,
            "tests": f"file://{cases_glob}",
        }
        config_path = work_dir / "promptfooconfig.json"
        config_path.write_text(json.dumps(config, indent=2))

        print(
            format_run_header(
                arm_count=len(providers),
                skill_name=skill_name,
                runtime=runtime.name,
                model=model,
                base_branch=base_branch,
                agents_changed=agents_changed,
                skill_changed=skill_changed,
            )
        )
        print()

        # Run promptfoo — state under .build, per-run report under files/
        PROMPTFOO_STATE_DIR.mkdir(parents=True, exist_ok=True)
        RESULTS_FILE.parent.mkdir(parents=True, exist_ok=True)
        result = subprocess.run(
            build_promptfoo_command(config_path, RESULTS_FILE, promptfoo_args),
            check=False,
            env={
                **os.environ,
                "PROMPTFOO_CONFIG_DIR": str(PROMPTFOO_STATE_DIR),
                **read_claude_token_env(runtime.name),
            },
        )

        # 0 = all passed, 100 = some assertions failed — both mean the eval
        # completed and the results were seen, which is what the hash proves.
        # Don't record partial runs (--filter* covers a subset of cases) or
        # runs with provider errors (nothing was actually evaluated).
        partial_run = any(arg.startswith("--filter") for arg in promptfoo_args)
        provider_errors = count_provider_errors(RESULTS_FILE)
        recorded = result.returncode in (0, 100) and not partial_run and not provider_errors
        if recorded:
            write_recorded_hash(guidance_hash, hash_file, skill_name if skill_suite is not None else None)
        hash_status = format_hash_status(
            recorded_in=hash_file.relative_to(repo.REPO_ROOT) if recorded else None,
            partial_run=partial_run,
            provider_errors=provider_errors,
        )
        if hash_status:
            print()
            print(hash_status)

        print()
        print(
            format_results_location(
                results_file=RESULTS_FILE.relative_to(repo.REPO_ROOT),
                state_dir=PROMPTFOO_STATE_DIR.relative_to(repo.REPO_ROOT),
                promptfoo_version=PROMPTFOO_VERSION,
            )
        )
        return result.returncode

    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
        runtime.stop()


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

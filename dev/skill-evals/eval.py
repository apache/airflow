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
arms with and without the guidance. Each arm is a shared clone of the
real repo — the agent sees actual source files.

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

PROMPTFOO_VERSION = "0.121.17"
SDK_PACKAGES = {
    "claude": "@anthropic-ai/claude-agent-sdk",
    "codex": "@openai/codex-sdk",
}
SUPPORTED_RUNTIMES = tuple(SDK_PACKAGES)

# Codex prefix-truncates project docs past project_doc_max_bytes, and the 32,768-byte
# default is already smaller than AGENTS.md — guidance appended at the end would be
# invisible to every arm while the eval still recorded a hash as proof it ran.
CODEX_PROJECT_DOC_MAX_BYTES = 1_048_576

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SCRIPT_DIR = Path(__file__).resolve().parent
AGENTS_SRC = REPO_ROOT / "AGENTS.md"
CASES_DIR = SCRIPT_DIR / "cases"
HASH_FILE = SCRIPT_DIR / "last-eval-hash.txt"
# One suite per skill: cases/*.yaml, the output-schema.json its answers follow, and
# the last-eval-hash.txt a SKILL_NAME run records.
SKILL_EVALS_DIR = SCRIPT_DIR / "skills"

# Tool state lives under .build (repo-scoped, established cleanup culture);
# per-run reports go to files/ per the AGENTS.md output convention.
PROMPTFOO_STATE_DIR = REPO_ROOT / ".build" / "promptfoo"
RESULTS_FILE = REPO_ROOT / "files" / "skill-evals" / "results.json"

# Shared with the check-eval-hash prek hook so recorded and verified hashes can't drift.
sys.path.insert(0, str(REPO_ROOT / "scripts" / "ci" / "prek"))
from check_eval_hash import compute_guidance_hash, compute_skill_hash, write_recorded_hash  # noqa: E402

OUTPUT_FORMAT = {
    "type": "json_schema",
    "schema": {
        "type": "object",
        "required": ["should_create", "type", "rationale"],
        "additionalProperties": False,
        "properties": {
            "should_create": {"type": "boolean"},
            "type": {
                "type": "string",
                "enum": ["bugfix", "feature", "improvement", "doc", "misc", "significant"],
            },
            "rationale": {"type": "string"},
        },
    },
}


def run(cmd: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, check=False, **kwargs)


def find_sdk_modules(runtime: str) -> Path:
    """Locate the prek node_modules dir containing the selected agent SDK.

    promptfoo resolves providers from the eval config's directory. The caller
    symlinks this directory next to the generated config.

    Only the hook's own install root counts, never promptfoo's nested
    node_modules: promptfoo declares both SDKs as optional dependencies, so a
    prek env holds two copies of each, and its bundled Codex build ships a
    binary whose Developer ID certificate Apple has revoked — macOS kills it on
    exec. Resolving by location rather than by version keeps the pins in
    .pre-commit-config.yaml the single source of truth.
    """
    sdk_package = SDK_PACKAGES[runtime]
    promptfoo_bin = shutil.which("promptfoo")
    if promptfoo_bin:
        # PROMPTFOO_DISABLE_UPDATE avoids an outdated version banner on stdout when a newer
        # promptfoo is published upstream, which would otherwise break this exact match.
        version = run(
            ["promptfoo", "--version"],
            env={
                **os.environ,
                "PROMPTFOO_DISABLE_UPDATE": "1",
                "PROMPTFOO_CONFIG_DIR": str(PROMPTFOO_STATE_DIR),
            },
        ).stdout.strip()
        if version == PROMPTFOO_VERSION:
            pf_pkg = Path(promptfoo_bin).resolve()
            while pf_pkg.name != "promptfoo" or not (pf_pkg / "package.json").is_file():
                if pf_pkg.parent == pf_pkg:
                    break
                pf_pkg = pf_pkg.parent
            install_root = pf_pkg.parent
            if install_root.joinpath(*sdk_package.split("/"), "package.json").is_file():
                return install_root
    hook = "run-skill-eval-codex" if runtime == "codex" else "run-skill-eval"
    print(
        f"Error: promptfoo {PROMPTFOO_VERSION} with {sdk_package} not found. Run the eval via:\n"
        f"  prek run {hook} --hook-stage manual --all-files",
        file=sys.stderr,
    )
    sys.exit(1)


def read_claude_token_env(runtime: str) -> dict[str, str]:
    """Return CLAUDE_CODE_OAUTH_TOKEN read from SKILL_EVAL_CLAUDE_TOKEN_FILE, if set.

    The token goes only into the promptfoo subprocess environment, so it does
    not have to be exported for the whole (agent) session.
    """
    token_file = os.environ.get("SKILL_EVAL_CLAUDE_TOKEN_FILE")
    if runtime != "claude" or not token_file:
        return {}
    try:
        token = Path(token_file).expanduser().read_text().strip()
    except OSError as e:
        print(f"Error: cannot read SKILL_EVAL_CLAUDE_TOKEN_FILE ({token_file}): {e}", file=sys.stderr)
        sys.exit(1)
    if not token:
        print(f"Error: SKILL_EVAL_CLAUDE_TOKEN_FILE ({token_file}) is empty.", file=sys.stderr)
        sys.exit(1)
    return {"CLAUDE_CODE_OAUTH_TOKEN": token}


def resolve_base_branch() -> str:
    result = run(["git", "-C", str(REPO_ROOT), "rev-parse", "--verify", "main"])
    if result.returncode == 0:
        return "main"
    branch = run(["git", "-C", str(REPO_ROOT), "rev-parse", "--abbrev-ref", "HEAD"]).stdout.strip()
    print(f"Warning: 'main' not found, using current branch '{branch}' as base")
    return branch


def git_show_file(base_branch: str, path: str, dest: Path) -> bool:
    result = run(["git", "-C", str(REPO_ROOT), "show", f"{base_branch}:{path}"])
    if result.returncode != 0:
        return False
    dest.write_text(result.stdout)
    return True


def create_arm(
    work_dir: Path,
    name: str,
    base_sha: str,
    agents_file: Path | None,
    skill_name: str | None = None,
    skill_file: Path | None = None,
) -> Path:
    """Create an arm checkout with the specified AGENTS.md and optional SKILL.md.

    A shared clone, unlike ``git worktree add``, writes nothing into the main
    repo's ``.git``, so the eval also runs where that is read-only, such as an
    agent sandbox.
    """
    arm_dir = work_dir / name
    for cmd in (
        ["git", "clone", "--quiet", "--shared", "--no-checkout", str(REPO_ROOT), str(arm_dir)],
        # Global hooks (e.g. a post-checkout hook) must not run in a throwaway clone.
        [
            "git",
            "-C",
            str(arm_dir),
            "-c",
            "core.hooksPath=/dev/null",
            "checkout",
            "--quiet",
            "--detach",
            base_sha,
        ],
    ):
        result = run(cmd)
        if result.returncode != 0:
            print(
                f"Error: '{' '.join(cmd[:4])} ...' failed for arm '{name}':\n{result.stderr.strip()}",
                file=sys.stderr,
            )
            sys.exit(1)

    # A base branch that still tracks the CLAUDE.md symlink would make the SDK
    # read CLAUDE.md files only (skipping nested AGENTS.md), unlike the other arms.
    (arm_dir / "CLAUDE.md").unlink(missing_ok=True)
    if agents_file is None:
        (arm_dir / "AGENTS.md").unlink(missing_ok=True)
    else:
        shutil.copy2(agents_file, arm_dir / "AGENTS.md")

    if skill_name and skill_file:
        skill_dir = arm_dir / ".agents" / "skills" / skill_name
        skill_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(skill_file, skill_dir / "SKILL.md")
        # Claude Code finds skills only in .claude/skills/, and a skill that is new in
        # this checkout has no symlink there on the base branch yet.
        claude_link = arm_dir / ".claude" / "skills" / skill_name
        if not claude_link.exists():
            claude_link.parent.mkdir(parents=True, exist_ok=True)
            claude_link.symlink_to(Path("..", "..", ".agents", "skills", skill_name))

    return arm_dir


def build_provider(
    label: str,
    working_dir: Path,
    model: str | None,
    skill_name: str | None = None,
    output_format: dict = OUTPUT_FORMAT,
) -> dict:
    config: dict = {
        "apiKeyRequired": False,
        "setting_sources": ["project"],
        "append_allowed_tools": ["Read", "Grep", "Glob"],
        "working_dir": str(working_dir),
        "output_format": output_format,
    }
    if model:
        config["model"] = model
    if skill_name:
        config["skills"] = [skill_name]
    return {"id": "anthropic:claude-agent-sdk", "label": label, "config": config}


def build_codex_provider(
    label: str,
    working_dir: Path,
    model: str | None,
    detect_skill_usage: bool = False,
    output_format: dict = OUTPUT_FORMAT,
) -> dict:
    config = {
        "approval_policy": "never",
        "cli_config": {
            "history": {"persistence": "none"},
            "project_doc_max_bytes": CODEX_PROJECT_DOC_MAX_BYTES,
        },
        "network_access_enabled": False,
        "output_schema": output_format["schema"],
        "sandbox_mode": "read-only",
        "web_search_mode": "disabled",
        "working_dir": str(working_dir),
    }
    if model:
        config["model"] = model
    if detect_skill_usage:
        config["enable_streaming"] = True
    return {
        "id": "openai:codex-sdk",
        "label": label,
        "config": config,
        "transform": "JSON.parse(output)",
    }


def get_runtime() -> str:
    runtime = os.environ.get("AGENT_RUNTIME", "claude").lower()
    if runtime not in SUPPORTED_RUNTIMES:
        choices = ", ".join(SUPPORTED_RUNTIMES)
        raise ValueError(f"AGENT_RUNTIME must be one of: {choices}; got {runtime!r}")
    return runtime


def count_provider_errors(results_file: Path) -> int:
    """Count results whose provider call errored (as opposed to failing an assertion)."""
    try:
        results = json.loads(results_file.read_text())["results"]["results"]
    except (OSError, KeyError, ValueError):
        return 0
    return sum(1 for r in results if (r.get("response") or {}).get("error"))


def main() -> int:
    try:
        runtime = get_runtime()
    except ValueError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    sdk_modules = find_sdk_modules(runtime)

    model = os.environ.get("MODEL")
    if not model and runtime == "claude":
        model = "claude-sonnet-4-6"
    skill_name = os.environ.get("SKILL_NAME")
    skill_src = None
    if skill_name:
        skill_src = REPO_ROOT / ".agents" / "skills" / skill_name / "SKILL.md"
        if not skill_src.is_file():
            print(f"Error: {skill_src} not found", file=sys.stderr)
            return 1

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
            print(f"Error: {schema_file} not found — every skill suite needs one", file=sys.stderr)
            return 1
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
            print(f"Error: EVAL_REPEAT must be a positive integer, got {repeat!r}", file=sys.stderr)
            return 1
        promptfoo_args += ["--repeat", repeat]

    if full_mode and skill_name:
        print(
            "Error: EVAL_FULL/--full cannot be combined with SKILL_NAME — the baseline"
            " arm has no skill, so the 'skill-used' assertion would always fail on it.",
            file=sys.stderr,
        )
        return 1

    base_branch = resolve_base_branch()

    # Hash before building arms so edits made mid-run aren't recorded as tested.
    if skill_suite is not None and skill_src is not None:
        guidance_hash = compute_skill_hash(skill_src, skill_suite)
    else:
        guidance_hash = compute_guidance_hash(AGENTS_SRC, CASES_DIR)

    # Temp dir for config and arm checkouts
    work_dir = Path(tempfile.mkdtemp())

    try:
        # promptfoo resolves the selected agent SDK from the config directory
        (work_dir / "node_modules").symlink_to(sdk_modules)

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

        print("Assembling arms (shared clones) ...")
        base_sha = run(["git", "-C", str(REPO_ROOT), "rev-parse", "--verify", base_branch]).stdout.strip()

        arm_main = create_arm(work_dir, "main", base_sha, main_agents, skill_name, main_skill)

        arm_working = None
        if need_working:
            arm_working = create_arm(work_dir, "working", base_sha, AGENTS_SRC, skill_name, skill_src)
        else:
            print("  AGENTS.md unchanged — skipping working arm")

        arm_baseline = None
        if full_mode:
            arm_baseline = create_arm(work_dir, "baseline", base_sha, None)

        # Generate config (JSON — valid promptfoo config, keeps the script stdlib-only)
        def provider(label: str, arm: Path, selected_skill: str | None = None) -> dict:
            if runtime == "codex":
                return build_codex_provider(
                    label, arm, model, detect_skill_usage=bool(selected_skill), output_format=output_format
                )
            return build_provider(label, arm, model, selected_skill, output_format=output_format)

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

        # Report
        model_label = model or "runtime default"
        if skill_name:
            print(
                f"Mode: {len(providers)} arms, skill '{skill_name}', runtime: {runtime}, model: {model_label}"
            )
        else:
            print(f"Mode: {len(providers)} arms, AGENTS.md only, runtime: {runtime}, model: {model_label}")

        print()
        print(f"Changes detected (vs {base_branch}):")
        print(f"  AGENTS.md — {'modified' if agents_changed else 'unchanged'}")
        if skill_name:
            print(f"  SKILL.md  — {'modified' if skill_changed else 'unchanged'} ({skill_name})")
        print()

        # Run promptfoo — state under .build, per-run report under files/
        PROMPTFOO_STATE_DIR.mkdir(parents=True, exist_ok=True)
        RESULTS_FILE.parent.mkdir(parents=True, exist_ok=True)
        result = subprocess.run(
            ["promptfoo", "eval", "-c", str(config_path), "--output", str(RESULTS_FILE), *promptfoo_args],
            check=False,
            env={
                **os.environ,
                "PROMPTFOO_CONFIG_DIR": str(PROMPTFOO_STATE_DIR),
                **read_claude_token_env(runtime),
            },
        )

        # 0 = all passed, 100 = some assertions failed — both mean the eval
        # completed and the results were seen, which is what the hash proves.
        # Don't record partial runs (--filter* covers a subset of cases) or
        # runs with provider errors (nothing was actually evaluated).
        partial_run = any(arg.startswith("--filter") for arg in promptfoo_args)
        provider_errors = count_provider_errors(RESULTS_FILE)
        if result.returncode in (0, 100) and not partial_run and not provider_errors:
            write_recorded_hash(guidance_hash, hash_file, skill_name if skill_suite is not None else None)
            print()
            print(f"Recorded eval run in {hash_file.relative_to(REPO_ROOT)} — commit it with your change.")
        elif partial_run:
            print()
            print("Partial run (--filter*) — hash not recorded; run the full case set to update it.")
        elif provider_errors:
            print()
            print(f"{provider_errors} provider error(s) — hash not recorded; fix the setup and rerun.")

        print()
        print(f"Results report: {RESULTS_FILE.relative_to(REPO_ROOT)}")
        print(
            f"View results: PROMPTFOO_CONFIG_DIR={PROMPTFOO_STATE_DIR.relative_to(REPO_ROOT)}"
            f" npx promptfoo@{PROMPTFOO_VERSION} view"
        )
        return result.returncode

    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

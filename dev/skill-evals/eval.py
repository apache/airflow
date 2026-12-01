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
"""Evals for AGENTS.md files and agent skills.

Coding agents follow AGENTS.md and agent skills when they work on Airflow, so a
change to these files changes what every contributor's agent does. This script
tests them like code: each suite under ``suites/`` holds cases, usually taken
from PR reviews, with the answer a reviewer expects.

Run it after you change AGENTS.md or a skill that a suite tests. It asks each
case with the file on ``main`` and with your changed file, and prints a table
that compares them. Other runs compare with no file (``EVAL_FULL=1``) or with
the file from before a rule was added (``EVAL_MODE=validate``). README.md
explains how to run it and how to read the results.

Terms used in this file:

- guidance: the files a suite tests, as listed under ``guidance:`` in suite.yaml.
- version: one copy of those files: ``main``, ``working``, ``baseline`` (none)
  or ``before <commit>``. Each version is one column of the results table.
- arm: the copy of the repository that an agent works in for one version.

Usage:
    prek run run-skill-eval --hook-stage manual --all-files
    prek run run-skill-eval-codex --hook-stage manual --all-files

Authentication: Claude Code session (claude /login), ANTHROPIC_API_KEY,
or a Codex CLI session (codex login), depending on the selected runtime.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import yaml

PROMPTFOO_VERSION = "0.121.17"
SDK_PACKAGES = {
    "claude": "@anthropic-ai/claude-agent-sdk",
    "codex": "@openai/codex-sdk",
}
SUPPORTED_RUNTIMES = tuple(SDK_PACKAGES)
# agent: a real agent session in an arm (a repo copy). guide: one call with the guide text
# as the only instructions, without a repo or tools.
SUPPORTED_MODES = ("agent", "guide")
# Used when a guide-mode version has no guide text (the baseline), so the call still
# replaces Claude Code's own system prompt.
NO_GUIDE_SYSTEM_PROMPT = "Answer the user's request."
# Keys the engine reads from a case; everything else is passed to promptfoo unchanged.
ENGINE_CASE_KEYS = ("mode", "before", "start_from", "setup")

# Codex prefix-truncates project docs past project_doc_max_bytes, and the 32,768-byte
# default is already smaller than AGENTS.md — guidance appended at the end would be
# invisible to every arm while the eval still recorded a hash as proof it ran.
CODEX_PROJECT_DOC_MAX_BYTES = 1_048_576

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SCRIPT_DIR = Path(__file__).resolve().parent
SUITES_DIR = SCRIPT_DIR / "suites"
# Removed from every arm: the cases and their expected answers live here.
EVAL_DIR = SCRIPT_DIR.relative_to(REPO_ROOT)

# Tool state lives under .build (repo-scoped, established cleanup culture);
# per-run reports go to files/ per the AGENTS.md output convention.
PROMPTFOO_STATE_DIR = REPO_ROOT / ".build" / "promptfoo"
RESULTS_DIR = REPO_ROOT / "files" / "skill-evals"

# Shared with the check-eval-hash prek hook so recorded and verified hashes can't drift.
sys.path.insert(0, str(REPO_ROOT / "scripts" / "ci" / "prek"))
from check_eval_hash import (  # noqa: E402
    HASH_FILE_NAME,
    SUITE_FILE_NAME,
    compute_suite_hash,
    find_suite_dirs,
    list_guidance_files,
    read_guidance_paths,
    read_recorded_hash,
    write_recorded_hash,
)


@dataclass(frozen=True)
class Suite:
    name: str
    directory: Path
    guidance: list[str]
    output_schema: dict
    modes: dict
    skill: str | None = None


@dataclass(frozen=True)
class Case:
    test: dict
    mode: str
    before: str | None = None
    start_from: str | None = None
    setup: list[dict] = field(default_factory=list)


@dataclass(frozen=True)
class Version:
    """One version of a suite's guidance; ``files`` is None for the no-guidance baseline."""

    label: str
    files: dict[str, bytes] | None


@dataclass
class Run:
    """One promptfoo invocation: these guidance versions, each asked all of these cases."""

    # All cases of a run share mode, starting commit and setup steps: promptfoo fixes each
    # provider's working directory, so cases needing a different arm need another run.

    versions: list[Version]
    cases: list[Case]
    start_from: str | None = None
    setup: list[dict] = field(default_factory=list)
    mode: str = "agent"
    # guide mode: the guidance files (with case vars filled in) that form the guide text
    system: list[str] = field(default_factory=list)
    results: list[dict] = field(default_factory=list)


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


def load_suite(directory: Path) -> Suite:
    """Read ``suite.yaml`` and the output schema it points to."""
    config = yaml.safe_load((directory / SUITE_FILE_NAME).read_text()) or {}
    modes = config.get("modes") or {}
    unknown = sorted(set(modes) - set(SUPPORTED_MODES))
    if not modes or unknown:
        raise ValueError(
            f"{directory / SUITE_FILE_NAME}: 'modes' must name one or more of {SUPPORTED_MODES}"
            + (f", got {unknown}" if unknown else "")
        )
    schema_name = config.get("output_schema")
    if not schema_name:
        raise ValueError(f"{directory / SUITE_FILE_NAME}: 'output_schema' is required")
    return Suite(
        name=directory.name,
        directory=directory,
        guidance=read_guidance_paths(directory),
        output_schema=json.loads((directory / schema_name).read_text()),
        modes={name: mode or {} for name, mode in modes.items()},
        skill=config.get("skill"),
    )


def load_suites(suites_dir: Path, selected: str | None) -> list[Suite]:
    """Load the suites to run: the one named, all of them, or by default those that need a run.

    A suite needs a run when its guidance or cases changed since its last recorded
    run, which is what the check-eval-hash hook reports. ``selected`` is a suite
    name or ``all``.
    """
    dirs = find_suite_dirs(suites_dir)
    if selected == "all":
        pass
    elif selected:
        dirs = [d for d in dirs if d.name == selected]
        if not dirs:
            available = ", ".join(d.name for d in find_suite_dirs(suites_dir))
            raise ValueError(f"SUITE={selected!r} not found; available: {available}, all")
    else:
        dirs = [d for d in dirs if compute_suite_hash(d, REPO_ROOT) != read_recorded_hash(d / HASH_FILE_NAME)]
    return [load_suite(d) for d in dirs]


def load_cases(suite: Suite) -> list[Case]:
    """Read ``cases.yaml``; a case without ``mode`` uses the suite's only mode."""
    tests = yaml.safe_load((suite.directory / "cases.yaml").read_text()) or []
    cases = []
    for test in tests:
        mode = test.get("mode")
        if mode is None:
            if len(suite.modes) != 1:
                raise ValueError(f"{suite.name}: case {test.get('description')!r} must set 'mode'")
            mode = next(iter(suite.modes))
        if mode not in suite.modes:
            raise ValueError(f"{suite.name}: case {test.get('description')!r} uses undeclared mode {mode!r}")
        setup = test.get("setup") or []
        if mode == "guide" and (setup or test.get("start_from")):
            raise ValueError(
                f"{suite.name}: case {test.get('description')!r}: start_from and setup only apply to agent mode"
            )
        for step in setup:
            if not isinstance(step, dict) or len(step) != 1 or next(iter(step)) not in SETUP_STEPS:
                raise ValueError(
                    f"{suite.name}: case {test.get('description')!r} has an invalid setup step {step!r};"
                    f" each step is a one-key mapping, one of {sorted(SETUP_STEPS)}"
                )
        promptfoo_test = {key: value for key, value in test.items() if key not in ENGINE_CASE_KEYS}
        if promptfoo_test.get("vars"):
            promptfoo_test["vars"] = {
                name: protect_from_templating(value) for name, value in promptfoo_test["vars"].items()
            }
        cases.append(
            Case(
                test=promptfoo_test,
                mode=mode,
                before=test.get("before"),
                start_from=test.get("start_from"),
                setup=setup,
            )
        )
    return cases


def protect_from_templating(value):
    """Return a case variable that promptfoo passes on as written, not as a template."""
    # promptfoo renders each top-level text variable as a Nunjucks template, which
    # breaks on i18n placeholders such as {{count, number}}. Nested values are not
    # rendered, so only plain strings need the raw block.
    if isinstance(value, str) and ("{{" in value or "{%" in value):
        return "{% raw %}" + value + "{% endraw %}"
    return value


def read_guidance(ref: str | None, paths: list[str]) -> dict[str, bytes]:
    """Return the guidance files at commit ``ref`` (or in the working tree when None), by path.

    Paths that did not exist yet at ``ref`` are simply absent from the result.
    """
    if ref is None:
        return {name: (REPO_ROOT / name).read_bytes() for name in list_guidance_files(REPO_ROOT, paths)}
    listing = subprocess.run(
        ["git", "-C", str(REPO_ROOT), "ls-tree", "-r", "-z", ref, "--", *paths],
        capture_output=True,
        check=True,
    ).stdout.decode()
    files = {}
    for entry in filter(None, listing.split("\0")):
        meta, name = entry.split("\t", 1)
        # Only regular files: symlinks (120000) and submodules (160000) are not guidance text.
        if meta.split()[0] in ("100644", "100755"):
            files[name] = subprocess.run(
                ["git", "-C", str(REPO_ROOT), "show", f"{ref}:{name}"], capture_output=True, check=True
            ).stdout
    return files


def apply_guidance(arm_dir: Path, paths: list[str], files: dict[str, bytes] | None) -> None:
    """Replace the guidance ``paths`` in ``arm_dir`` with ``files`` (None removes them)."""
    for path in paths:
        target = arm_dir / path.rstrip("/")
        if target.is_dir() and not target.is_symlink():
            shutil.rmtree(target)
        elif target.exists() or target.is_symlink():
            target.unlink()
    for name, content in (files or {}).items():
        target = arm_dir / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)


def export_tree(sha: str, dest: Path) -> Path:
    """Write the files tracked at commit ``sha`` into ``dest``, without any git history.

    Creates ``dest``; leaves the repository itself untouched.
    """
    # Not a clone: the agent must not find later commits or other branches. Not
    # `git archive` either: .gitattributes marks contributing-docs/, newsfragments and
    # more export-ignore, and an agent should still see those. A temporary index
    # exports every tracked file and writes nothing to the repo's own .git.
    index = dest.parent / f"{dest.name}.index"
    env = {**os.environ, "GIT_INDEX_FILE": str(index)}
    for cmd in (
        ["git", "-C", str(REPO_ROOT), "read-tree", sha],
        ["git", "-C", str(REPO_ROOT), "checkout-index", "--all", f"--prefix={dest}/"],
    ):
        result = run(cmd, env=env)
        if result.returncode != 0:
            print(f"Error: '{' '.join(cmd[3:5])}' failed:\n{result.stderr.strip()}", file=sys.stderr)
            sys.exit(1)
    index.unlink()
    return dest


def prepare_base(sha: str, dest: Path) -> Path:
    """Export commit ``sha`` as the base all arms of a run are copied from.

    Creates ``dest``, without the files an agent under evaluation must not see.
    """
    export_tree(sha, dest)
    # The cases and their expected answers.
    shutil.rmtree(dest / EVAL_DIR, ignore_errors=True)
    # Older commits track CLAUDE.md -> AGENTS.md symlinks; with them Claude reads only
    # CLAUDE.md files, unlike on current main.
    for link in dest.rglob("CLAUDE.md"):
        if link.is_symlink():
            link.unlink()
    return dest


def create_arm(arm_dir: Path, base_dir: Path, guidance: list[str], files: dict[str, bytes] | None) -> Path:
    """Create the arm for one guidance version: a copy of the base with that version's guidance.

    Creates ``arm_dir``; the base is left as it was.
    """
    # Hard links make an arm cost directory entries rather than another 260 MB tree.
    # Safe only because agents get read-only access and every edit (apply_guidance,
    # setup steps) replaces a file instead of writing through its link.
    shutil.copytree(base_dir, arm_dir, symlinks=True, copy_function=os.link)
    apply_guidance(arm_dir, guidance, files)
    return arm_dir


def replace_file(path: Path, content: str) -> None:
    """Replace ``path`` with a new file holding ``content``, leaving hard-linked copies unchanged."""
    path.unlink()
    path.write_text(content)


def edit_json(arm_dir: Path, args: dict) -> None:
    """Setup step: set chosen values in an arm's JSON files, e.g. to hide the answer a case asks for.

    Rewrites the matching files in the arm. Raises ValueError when a key or pattern
    matches nothing, so a typo cannot silently leave the answer in place.
    """
    unknown = sorted(set(args) - {"files", "keys", "values_matching", "set"})
    if (
        unknown
        or "set" not in args
        or not args.get("files")
        or not (args.get("keys") or args.get("values_matching"))
    ):
        raise ValueError(
            f"edit_json needs 'files', 'set' and 'keys' and/or 'values_matching'; got {sorted(args)}"
        )
    paths = sorted({path for pattern in args["files"] for path in arm_dir.glob(pattern) if path.is_file()})
    if not paths:
        raise ValueError(f"edit_json: no files match {args['files']}")
    keys = args.get("keys") or []
    pattern = re.compile(args["values_matching"]) if args.get("values_matching") else None
    found_keys: set[str] = set()
    matched_values = 0

    def replace_matching(node):
        nonlocal matched_values
        if isinstance(node, dict):
            return {key: replace_matching(value) for key, value in node.items()}
        if isinstance(node, list):
            return [replace_matching(value) for value in node]
        if isinstance(node, str) and pattern.search(node):
            matched_values += 1
            return args["set"]
        return node

    for path in paths:
        data = json.loads(path.read_text())
        for key in keys:
            *parents, leaf = key.split(".")
            node = data
            for part in parents:
                node = node.get(part) if isinstance(node, dict) else None
            if isinstance(node, dict) and leaf in node:
                node[leaf] = args["set"]
                found_keys.add(key)
        if pattern:
            data = replace_matching(data)
        replace_file(path, json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    missing = sorted(set(keys) - found_keys)
    if missing:
        raise ValueError(f"edit_json: keys {missing} not found in {args['files']}")
    if pattern and not matched_values:
        raise ValueError(f"edit_json: no value in {args['files']} matches {args['values_matching']!r}")


# Setup steps put an arm into a case's starting state. Keep them generic (no skill names):
# a suite needing something new adds a general step here.
SETUP_STEPS = {"edit_json": edit_json}


def apply_setup(arm_dir: Path, steps: list[dict]) -> None:
    """Apply a case's setup steps to its arm, in order."""
    for step in steps:
        ((name, args),) = step.items()
        SETUP_STEPS[name](arm_dir, args)


def plan_runs(suite: Suite, cases: list[Case], base_ref: str, full: bool, validate: bool) -> list[Run]:
    """Group a suite's cases into promptfoo runs and pick the guidance versions each run compares."""
    main_files = read_guidance(base_ref, suite.guidance)
    versions = [Version("main", main_files)]
    working_files = read_guidance(None, suite.guidance)
    # An unchanged working copy would only repeat main.
    if working_files != main_files:
        versions.append(Version("working", working_files))
    if full:
        versions.append(Version("baseline", None))
    groups: dict[str, list[Case]] = {}
    for case in cases:
        system = resolve_system_files(suite, case, working_files)
        key = json.dumps([case.mode, system, case.start_from, case.setup], sort_keys=True)
        groups.setdefault(key, []).append(case)
    runs = []
    for group in groups.values():
        first = group[0]
        system = resolve_system_files(suite, first, working_files)
        runs.append(Run(versions, group, first.start_from, first.setup, first.mode, system))
        # Validate runs add each case's `before:` version, asked only of the cases naming it.
        if validate:
            for ref in sorted({case.before for case in group if case.before}):
                runs.append(
                    Run(
                        [Version(f"before {ref}", read_guidance(ref, suite.guidance))],
                        [case for case in group if case.before == ref],
                        first.start_from,
                        first.setup,
                        first.mode,
                        system,
                    )
                )
    return runs


def resolve_system_files(suite: Suite, case: Case, working_files: dict[str, bytes]) -> list[str]:
    """Return the guide-mode files of ``case``, with ``{var}`` filled from the case's vars."""
    if case.mode != "guide":
        return []
    names = [
        name.format_map(case.test.get("vars") or {}) for name in suite.modes["guide"].get("system") or []
    ]
    missing = [name for name in names if name not in working_files]
    if not names or missing:
        raise ValueError(
            f"{suite.name}: guide mode 'system' must list guidance files; not guidance: {missing or 'none listed'}"
        )
    return names


def render_guide(version: Version, system: list[str]) -> str:
    """Join a version's copies of the guide files; files missing at that version are skipped."""
    files = version.files or {}
    return "\n\n".join(files[name].decode() for name in system if name in files)


def build_provider(
    label: str,
    working_dir: Path | None,
    model: str | None,
    output_schema: dict,
    skill_name: str | None = None,
    system_prompt: str | None = None,
) -> dict:
    """Claude provider: an agent in ``working_dir``, or with ``system_prompt`` a plain guided call."""
    config: dict = {
        "apiKeyRequired": False,
        # Without an explicit list promptfoo allows Read/Grep/Glob/LS on any path, so the
        # agent could read the real checkout, other arms or past eval transcripts. With
        # none listed, Claude Code still reads inside working_dir and denies the rest.
        "custom_allowed_tools": [],
        # Login stays in the user's Claude home, so isolate per run instead: keep this
        # session out of ~/.claude/projects and keep the user's auto-memory out of it.
        "persist_session": False,
        "env": {"CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1"},
        # Omitted, the SDK loads every settings source, including the user's.
        "setting_sources": ["project"] if working_dir else [],
        "output_format": {"type": "json_schema", "schema": output_schema},
    }
    if working_dir:
        config["working_dir"] = str(working_dir)
        # The agent only needs to read. Claude Code would still auto-approve read-only
        # shell commands (which can reach outside the arm) and offer the editing tools.
        config["disallowed_tools"] = ["Bash", "Edit", "Write", "NotebookEdit", "WebFetch", "WebSearch"]
    else:
        # No built-in tools at all: their definitions would otherwise be sent (and
        # cache-written) on every call, about half the input of a guide-mode call.
        config["tools"] = []
    if system_prompt is not None:
        config["custom_system_prompt"] = system_prompt or NO_GUIDE_SYSTEM_PROMPT
    if model:
        config["model"] = model
    if skill_name:
        config["skills"] = [skill_name]
    return {"id": "anthropic:claude-agent-sdk", "label": label, "config": config}


def prepare_codex_home(home: Path, sdk_modules: Path) -> Path:
    """Create a throwaway Codex home for the eval: the user's login plus an isolating config.

    Creates ``home`` with a link to the user's ``auth.json`` and a ``config.toml``.
    The user's own Codex config, memories and past sessions stay out of the eval,
    and new sessions are written here, to be deleted with it.
    """
    home.mkdir(parents=True, exist_ok=True)
    auth = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex") / "auth.json"
    if auth.is_file():
        (home / "auth.json").symlink_to(auth)
    # Codex's read-only sandbox can still read the whole disk, so a permission profile
    # limits reads to the arm (":workspace_roots") and what shell commands need
    # (":minimal"). Its sandbox launcher re-runs the Codex binary through an alias
    # under tmp/, so tmp/ and the Codex package must stay readable too.
    readable = [home / "tmp", sdk_modules / "@openai"]
    # Written here rather than passed as cli_config: the SDK turns nested config into
    # dotted --config keys, which cannot express keys such as ":root".
    (home / "config.toml").write_text(
        'default_permissions = "eval-arm"\n'
        "\n"
        "[history]\n"
        'persistence = "none"\n'
        "\n"
        "[permissions.eval-arm.filesystem]\n"
        '":root" = "deny"\n'
        '":minimal" = "read"\n'
        + "".join(f'{json.dumps(str(path))} = "read"\n' for path in readable)
        + '":workspace_roots" = { "." = "read" }\n'
    )
    return home


def build_codex_provider(
    label: str,
    working_dir: Path,
    model: str | None,
    output_schema: dict,
    codex_home: Path | None,
    detect_skill_usage: bool = False,
) -> dict:
    if codex_home is None:
        raise ValueError("Codex runs need the throwaway CODEX_HOME from prepare_codex_home")
    config = {
        "approval_policy": "never",
        "cli_config": {"project_doc_max_bytes": CODEX_PROJECT_DOC_MAX_BYTES},
        "cli_env": {"CODEX_HOME": str(codex_home)},
        "network_access_enabled": False,
        "output_schema": output_schema,
        # Arms are exported without .git so that history can't leak answers.
        "skip_git_repo_check": True,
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


def read_results(results_file: Path) -> list[dict]:
    try:
        return json.loads(results_file.read_text())["results"]["results"]
    except (OSError, KeyError, ValueError):
        return []


def find_call_error(result: dict) -> str | None:
    """Return why a call produced no answer to grade, or None when it answered."""
    response = result.get("response")
    # No response at all: promptfoo failed before calling the model, e.g. while
    # rendering the prompt. Its message is then on the result itself.
    if not response:
        return str(result.get("error") or "no response")
    return response.get("error")


def count_provider_errors(results: list[dict]) -> int:
    """Count calls that produced no answer to grade (as opposed to a wrong answer)."""
    return sum(1 for result in results if find_call_error(result))


def format_summary(runs: list[Run]) -> str:
    """Return the results table: one row per case, one column per guidance version, then totals."""
    labels = list(dict.fromkeys(version.label for r in runs for version in r.versions))
    counts: dict[str, dict[str, list[int]]] = defaultdict(lambda: defaultdict(lambda: [0, 0, 0]))
    errors: dict[str, int] = defaultdict(int)
    tools: dict[str, int] = defaultdict(int)
    cost = 0.0
    calls = 0
    for r in runs:
        for result in r.results:
            description = f"[{r.mode}] " + (
                result.get("testCase", {}).get("description") or "(no description)"
            )
            cell = counts[description][result["provider"]["label"]]
            error = find_call_error(result)
            # A call that never answered (e.g. a usage limit) is shown as "+N err",
            # so it is not mistaken for a wrong answer.
            if error:
                cell[2] += 1
                errors[str(error).splitlines()[0][:200]] += 1
            else:
                cell[0] += bool(result.get("success"))
                cell[1] += 1
            # Claude results list each tool call (with its input) in metadata.toolCalls;
            # the Codex provider records them only when streaming.
            for call in ((result.get("response") or {}).get("metadata") or {}).get("toolCalls") or []:
                tools[call.get("name", "?")] += 1
            cost += (result.get("response") or {}).get("cost") or 0
            calls += 1
    width = max([len(d) for d in counts] + [4])
    lines = ["case".ljust(width) + "".join(f"  {label:>14}" for label in labels)]
    for description, cells in counts.items():
        row = description.ljust(width)
        for label in labels:
            passed, total, failed = cells.get(label, (0, 0, 0))
            text = f"{passed}/{total}" if total or failed else "-"
            if failed:
                text += f" +{failed} err"
            row += f"  {text:>14}"
        lines.append(row)
    lines.append(f"{calls} calls, total cost ${cost:.2f}")
    if tools:
        lines.append("tool calls: " + ", ".join(f"{name} {count}" for name, count in sorted(tools.items())))
    lines += [f"{count} x provider error: {message}" for message, count in errors.items()]
    return "\n".join(lines)


def slugify(label: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "-", label).strip("-")


def get_base(ref: str, work_dir: Path, bases: dict[str, Path]) -> Path:
    """Return the exported tree of ``ref``, exporting it on first use."""
    result = run(["git", "-C", str(REPO_ROOT), "rev-parse", "--verify", f"{ref}^{{commit}}"])
    if result.returncode != 0:
        raise ValueError(f"start_from {ref!r} is not a commit: {result.stderr.strip()}")
    sha = result.stdout.strip()
    if sha not in bases:
        bases[sha] = prepare_base(sha, work_dir / f"base-{sha[:12]}")
    return bases[sha]


def run_suite(
    suite: Suite,
    *,
    work_dir: Path,
    runtime: str,
    model: str | None,
    base_ref: str,
    bases: dict[str, Path],
    codex_home: Path | None,
    full: bool,
    validate: bool,
    promptfoo_args: list[str],
) -> int:
    """Run every planned promptfoo invocation of ``suite``; record its hash if the run was complete."""
    # Hash before building arms so edits made mid-run aren't recorded as tested.
    suite_hash = compute_suite_hash(suite.directory, REPO_ROOT)
    cases = load_cases(suite)
    runs = plan_runs(suite, cases, base_ref, full, validate)
    results_dir = RESULTS_DIR / suite.name
    results_dir.mkdir(parents=True, exist_ok=True)
    for stale in results_dir.glob("run-*.json"):
        stale.unlink()

    print(
        f"Suite {suite.name}: guidance {', '.join(suite.guidance)}; runtime {runtime}; model {model or 'default'}",
        flush=True,
    )
    returncodes = []
    for index, planned in enumerate(runs):
        start_ref = planned.start_from or base_ref
        where = (
            f"guide {', '.join(planned.system)}"
            if planned.mode == "guide"
            else f"agent from {start_ref}, {len(planned.setup)} setup step(s)"
        )
        print(
            f"  Run {index + 1}/{len(runs)}: {', '.join(v.label for v in planned.versions)};"
            f" {where}; {len(planned.cases)} case(s)",
            flush=True,
        )
        providers = []
        for version in planned.versions:
            arm_dir = work_dir / f"{suite.name}-{index}-{slugify(version.label)}"
            if planned.mode == "guide":
                guide = render_guide(version, planned.system)
                if runtime == "codex":
                    # Codex has no system-prompt option; an AGENTS.md in an otherwise empty
                    # directory is how it receives instructions.
                    arm_dir.mkdir()
                    if guide:
                        (arm_dir / "AGENTS.md").write_text(guide)
                    providers.append(
                        build_codex_provider(version.label, arm_dir, model, suite.output_schema, codex_home)
                    )
                else:
                    providers.append(
                        build_provider(version.label, None, model, suite.output_schema, system_prompt=guide)
                    )
                continue
            arm = create_arm(arm_dir, get_base(start_ref, work_dir, bases), suite.guidance, version.files)
            apply_setup(arm, planned.setup)
            if runtime == "codex":
                providers.append(
                    build_codex_provider(
                        version.label,
                        arm,
                        model,
                        suite.output_schema,
                        codex_home,
                        detect_skill_usage=bool(suite.skill),
                    )
                )
            else:
                providers.append(build_provider(version.label, arm, model, suite.output_schema, suite.skill))
        config = {
            "prompts": [suite.modes[planned.mode].get("prompt", "{{request}}")],
            "providers": providers,
            "defaultTest": {"options": {"disableVarExpansion": True}},
            "tests": [case.test for case in planned.cases],
        }
        config_path = work_dir / f"{suite.name}-{index}-promptfooconfig.json"
        config_path.write_text(json.dumps(config, indent=2))
        results_file = results_dir / f"run-{index + 1}.json"
        result = subprocess.run(
            ["promptfoo", "eval", "-c", str(config_path), "--output", str(results_file), *promptfoo_args],
            check=False,
            env={
                **os.environ,
                "PROMPTFOO_CONFIG_DIR": str(PROMPTFOO_STATE_DIR),
                **read_claude_token_env(runtime),
            },
        )
        planned.results = read_results(results_file)
        returncodes.append(result.returncode)

    print()
    print(format_summary(runs))
    print(f"Results: {results_dir.relative_to(REPO_ROOT)}/")

    # 0 = all passed, 100 = some assertions failed — both mean the eval
    # completed and the results were seen, which is what the hash proves.
    # Don't record partial runs (--filter* covers a subset of cases) or
    # runs with provider errors (nothing was actually evaluated).
    partial_run = any(arg.startswith("--filter") for arg in promptfoo_args)
    provider_errors = sum(count_provider_errors(r.results) for r in runs)
    completed = all(code in (0, 100) for code in returncodes)
    hash_file = suite.directory / HASH_FILE_NAME
    if completed and not partial_run and not provider_errors:
        write_recorded_hash(suite_hash, hash_file)
        print(f"Recorded eval run in {hash_file.relative_to(REPO_ROOT)}. Commit it with your change.")
    elif partial_run:
        print("Partial run (--filter*) — hash not recorded; run the full case set to update it.")
    elif provider_errors:
        print(f"{provider_errors} provider error(s) — hash not recorded; fix the setup and rerun.")
    failures = [code for code in returncodes if code not in (0, 100)]
    if failures:
        return failures[0]
    return 100 if 100 in returncodes else 0


def main() -> int:
    if os.environ.get("SKILL_NAME"):
        print(
            "Error: SKILL_NAME is gone because a suite names the guidance it tests. Use SUITE=<suite name>.",
            file=sys.stderr,
        )
        return 1
    try:
        runtime = get_runtime()
        suites = load_suites(SUITES_DIR, os.environ.get("SUITE"))
    except ValueError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    if not suites:
        print(
            "No suite's guidance or cases changed since its last run, so there is nothing to run."
            " Use SUITE=<name> or SUITE=all to run anyway."
        )
        return 0
    sdk_modules = find_sdk_modules(runtime)

    model = os.environ.get("MODEL")
    if not model and runtime == "claude":
        model = "claude-sonnet-4-6"

    # Parse flags — argv (hook entry args) plus single-value env knobs,
    # since `prek run` can't forward arguments. No filter knob on purpose:
    # a lingering export must not be able to change what the proof claims.
    full = "--full" in sys.argv or os.environ.get("EVAL_FULL", "").lower() in ("1", "true")
    validate = os.environ.get("EVAL_MODE", "").lower() == "validate"
    promptfoo_args = [a for a in sys.argv[1:] if a != "--full"]
    repeat = os.environ.get("EVAL_REPEAT")
    if repeat:
        if not repeat.isdigit() or int(repeat) < 1:
            print(f"Error: EVAL_REPEAT must be a positive integer, got {repeat!r}", file=sys.stderr)
            return 1
        promptfoo_args += ["--repeat", repeat]

    base_ref = resolve_base_branch()

    PROMPTFOO_STATE_DIR.mkdir(parents=True, exist_ok=True)
    work_dir = Path(tempfile.mkdtemp())
    codex_home = None
    try:
        # promptfoo resolves the selected agent SDK from the config directory
        (work_dir / "node_modules").symlink_to(sdk_modules)
        bases: dict[str, Path] = {}
        if runtime == "codex":
            # Under .build, not /tmp: Codex refuses to create its sandbox launcher alias in /tmp.
            codex_home = prepare_codex_home(
                Path(tempfile.mkdtemp(prefix="skill-eval-codex-home-", dir=PROMPTFOO_STATE_DIR.parent)),
                sdk_modules,
            )
        returncodes = [
            run_suite(
                suite,
                work_dir=work_dir,
                runtime=runtime,
                model=model,
                base_ref=base_ref,
                bases=bases,
                codex_home=codex_home,
                full=full,
                validate=validate,
                promptfoo_args=promptfoo_args,
            )
            for suite in suites
        ]
    except ValueError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
        if codex_home:
            shutil.rmtree(codex_home, ignore_errors=True)

    print(
        f"View results: PROMPTFOO_CONFIG_DIR={PROMPTFOO_STATE_DIR.relative_to(REPO_ROOT)} npx promptfoo@{PROMPTFOO_VERSION} view"
    )
    failures = [code for code in returncodes if code not in (0, 100)]
    if failures:
        return failures[0]
    return 100 if 100 in returncodes else 0


if __name__ == "__main__":
    raise SystemExit(main())

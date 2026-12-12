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
tests them like code: each suite under ``suites/`` holds cases, usually taken
from PR reviews, with the answer a reviewer expects. Every case is a real agent
session in a copy of the repository.

Run it after you change AGENTS.md or a skill that a suite tests. It asks each
case with the file on ``main`` and with your changed file, and prints a table
that compares them. Other runs compare with no file (``EVAL_FULL=1``) or with
the file from before a case's rule was added (``EVAL_MODE=validate``). README.md
explains how to run it and how to read the results.

Terms used in this file:

- subject: the files a suite tests, named by the suite's folder (see
  ``check_eval_hash.find_subject_paths``).
- version: one copy of the subject: ``main``, ``working``, ``baseline`` (none)
  or ``before <commit>``. Each version is one column of the results table.
- arm: the copy of the repository that an agent works in for one version.
- runtime: the agent that answers, Claude or Codex, with its isolation settings.
- metric: the name a case's check reports under, such as ``answer`` or ``skill-loaded``.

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
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from math import comb
from pathlib import Path
from typing import Protocol

import yaml

PROMPTFOO_VERSION = "0.121.17"
# Every case gives the agent its task in the ``request`` variable.
PROMPT = "{{request}}"
# The JSON schema of the answer, in the suite folder or the nearest folder above it.
SCHEMA_FILE_NAME = "schema.json"
# Keys the engine reads from a case; everything else is passed to promptfoo unchanged.
ENGINE_CASE_KEYS = ("rule_added_in", "start_from", "setup")
ROOT_AGENTS_MD = "AGENTS.md"

# Codex cuts project docs off at project_doc_max_bytes, and the 32,768-byte default is
# smaller than AGENTS.md. Rules at the end would then reach no arm, while the eval
# still recorded a hash for the run.
CODEX_PROJECT_DOC_MAX_BYTES = 1_048_576

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SCRIPT_DIR = Path(__file__).resolve().parent
SUITES_DIR = SCRIPT_DIR / "suites"
# Removed from every arm: the cases and their expected answers live here.
EVAL_DIR = SCRIPT_DIR.relative_to(REPO_ROOT)

# promptfoo's history and cache go to the git-ignored .build; reports go to files/, as
# AGENTS.md asks for generated output.
BUILD_DIR = REPO_ROOT / ".build"
PROMPTFOO_STATE_DIR = BUILD_DIR / "promptfoo"
RESULTS_DIR = REPO_ROOT / "files" / "skill-evals"

# Shared with the check-eval-hash prek hook so recorded and checked hashes can't drift.
sys.path.insert(0, str(REPO_ROOT / "scripts" / "ci" / "prek"))
from check_eval_hash import (  # noqa: E402
    CASES_FILE_NAME,
    HASH_FILE_NAME,
    compute_suite_hash,
    find_subject_paths,
    find_suite_dirs,
    get_skill_name,
    get_suite_name,
    is_suite_stale,
    list_files,
    write_recorded_hash,
)


@dataclass(frozen=True)
class Options:
    """How to run the eval. ``prek run`` cannot forward arguments, so most come from the environment."""

    runtime: str
    model: str | None
    suite: str | None
    full: bool
    validate: bool
    repeat: int
    claude_token_file: Path | None
    promptfoo_args: list[str]


@dataclass(frozen=True)
class Case:
    """One case of ``cases.yaml``: the promptfoo test plus the keys the engine reads."""

    test: dict
    # The commit that added the case's rule; validate runs ask the case with the subject
    # from its parent.
    rule_added_in: str | None = None
    # The commit the arm is copied from, instead of the base commit.
    start_from: str | None = None
    setup: list[dict] = field(default_factory=list)


@dataclass(frozen=True)
class Suite:
    """A suite's settings and cases, checked and ready to plan."""

    name: str
    directory: Path
    subject: list[str]
    # The skill the suite tests, or None for the AGENTS.md suite.
    skill: str | None
    output_schema: dict
    cases: list[Case]


@dataclass(frozen=True)
class Version:
    """One version of a suite's subject; ``files`` is None for the baseline, which has none."""

    label: str
    files: dict[str, bytes] | None


@dataclass(frozen=True)
class SetupStep:
    """A step that puts an arm into a case's starting state, such as hiding the answer.

    ``check`` runs when cases load, so a bad step fails before any call. Keep steps
    generic (no skill names): a suite that needs something new adds a general step.
    """

    check: Callable[[dict], None]
    apply: Callable[[Path, dict], None]


@dataclass(frozen=True)
class Run:
    """One promptfoo invocation: each of these versions asked each of these cases.

    All cases of a run share their starting commit and setup steps: promptfoo fixes
    each provider's working directory, so cases needing a different arm need another run.
    """

    versions: list[Version]
    cases: list[Case]
    start_from: str | None = None
    setup: list[dict] = field(default_factory=list)


@dataclass(frozen=True)
class RunOutcome:
    """What one promptfoo run returned: its exit code and one result per answer."""

    run: Run
    returncode: int
    results: list[dict]


@dataclass
class Tally:
    """How many of a set of answers passed, and how many calls never answered."""

    passed: int = 0
    answered: int = 0
    errors: int = 0


class Runtime(Protocol):
    """An agent that answers cases, as promptfoo providers, kept away from the user's own setup.

    Claude takes its isolation as SDK options on each call; Codex reads its setup from
    folders, so it gets throwaway ones.
    """

    name: str
    sdk_package: str
    hook: str
    default_model: str | None

    def start(self, sdk_modules: Path) -> None: ...

    def stop(self) -> None: ...

    def get_env(self) -> dict[str, str]: ...

    def build_provider(self, label: str, arm: Path, suite: Suite, model: str | None) -> dict: ...


def run(cmd: list[str], **kwargs) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, check=False, **kwargs)


def read_options(argv: list[str], environ: Mapping[str, str]) -> Options:
    """Read and check every option; raise ValueError for an unusable value.

    There is no filter option on purpose: a lingering export must not be able to
    change which cases a recorded hash claims were run.
    """
    if environ.get("SKILL_NAME"):
        raise ValueError("SKILL_NAME is gone because a suite's folder names what it tests. Use SUITE=<name>.")
    runtime = environ.get("AGENT_RUNTIME", "claude").lower()
    if runtime not in RUNTIMES:
        raise ValueError(f"AGENT_RUNTIME must be one of: {', '.join(RUNTIMES)}; got {runtime!r}")
    repeat = environ.get("EVAL_REPEAT", "1")
    if not repeat.isdigit() or int(repeat) < 1:
        raise ValueError(f"EVAL_REPEAT must be a positive integer, got {repeat!r}")
    token_file = environ.get("SKILL_EVAL_CLAUDE_TOKEN_FILE")
    return Options(
        runtime=runtime,
        model=environ.get("MODEL") or None,
        suite=environ.get("SUITE") or None,
        full="--full" in argv or environ.get("EVAL_FULL", "").lower() in ("1", "true"),
        validate=environ.get("EVAL_MODE", "").lower() == "validate",
        repeat=int(repeat),
        claude_token_file=Path(token_file).expanduser() if token_file else None,
        promptfoo_args=[arg for arg in argv if arg != "--full"],
    )


def load_suites(suites_dir: Path, selected: str | None) -> list[Suite]:
    """Load and check the suites to run, before anything is run or paid for.

    ``selected`` is a suite name (``agents-md``), a group (``airflow-translations``
    runs every suite under it) or ``all``. By default only the suites whose subject
    or cases changed since their last recorded run are loaded, which is what the
    check-eval-hash hook reports.
    """
    dirs = {get_suite_name(d, suites_dir): d for d in find_suite_dirs(suites_dir)}
    if selected == "all":
        chosen = list(dirs.values())
    elif selected:
        chosen = [d for name, d in dirs.items() if name == selected or name.startswith(f"{selected}/")]
        if not chosen:
            raise ValueError(f"SUITE={selected!r} not found; available: {', '.join(dirs)}, all")
    else:
        chosen = [d for d in dirs.values() if is_suite_stale(d, suites_dir, REPO_ROOT)]
    return [load_suite(d, suites_dir) for d in chosen]


def load_suite(directory: Path, suites_dir: Path) -> Suite:
    """Read one suite's cases and answer schema; raise ValueError for anything invalid."""
    name = get_suite_name(directory, suites_dir)
    subject = find_subject_paths(name, REPO_ROOT)
    schema_path = find_schema_file(directory, suites_dir)
    return Suite(
        name=name,
        directory=directory,
        subject=subject,
        skill=get_skill_name(name),
        output_schema=json.loads(schema_path.read_text()),
        cases=load_cases(name, directory, subject),
    )


def find_schema_file(directory: Path, suites_dir: Path) -> Path:
    """Return the ``schema.json`` nearest to the suite: in its folder, else in a group folder above it.

    Raises ValueError when there is none. Only these folders count, because the
    suite's hash covers their files and no others.
    """
    for folder in (directory, *directory.parents):
        if folder == suites_dir:
            break
        if (folder / SCHEMA_FILE_NAME).is_file():
            return folder / SCHEMA_FILE_NAME
    raise ValueError(
        f"{get_suite_name(directory, suites_dir)}: no {SCHEMA_FILE_NAME} in the suite folder"
        " or a group folder above it"
    )


def load_cases(suite_name: str, directory: Path, subject: list[str]) -> list[Case]:
    """Read ``cases.yaml``; raise ValueError for a case the engine cannot run."""
    tests = yaml.safe_load((directory / CASES_FILE_NAME).read_text()) or []
    if not tests:
        raise ValueError(f"{suite_name}: cases.yaml has no cases")
    cases = []
    for test in tests:
        where = f"{suite_name}: case {test.get('description')!r}"
        request = (test.get("vars") or {}).get("request")
        if not isinstance(request, str) or not request.strip():
            raise ValueError(f"{where} needs vars.request, the task the agent is given")
        setup = test.get("setup") or []
        for step in setup:
            check_setup_step(step, where)
        rule_added_in = test.get("rule_added_in")
        start_from = test.get("start_from")
        cases.append(
            Case(
                test=build_promptfoo_test(test),
                rule_added_in=resolve_rule_commit(rule_added_in, subject, where) if rule_added_in else None,
                start_from=resolve_commit(start_from, f"{where}: start_from") if start_from else None,
                setup=setup,
            )
        )
    return cases


def build_promptfoo_test(test: dict) -> dict:
    """Return the case as promptfoo reads it: without the engine's keys, its text kept literal."""
    promptfoo_test = {key: value for key, value in test.items() if key not in ENGINE_CASE_KEYS}
    if promptfoo_test.get("vars"):
        promptfoo_test["vars"] = {
            name: protect_from_templating(value) for name, value in promptfoo_test["vars"].items()
        }
    if promptfoo_test.get("assert"):
        promptfoo_test["assert"] = [
            {**check, "value": protect_from_templating(check["value"])}
            if isinstance(check, dict) and "value" in check
            else check
            for check in promptfoo_test["assert"]
        ]
    return promptfoo_test


def protect_from_templating(value):
    """Return a case variable or check value that promptfoo passes on as written, not as a template."""
    # promptfoo renders top-level text variables and check values as Nunjucks templates,
    # which breaks on i18n placeholders such as {{count, number}}. Nested values are not
    # rendered, so only plain strings need the raw block.
    if isinstance(value, str) and ("{{" in value or "{%" in value):
        return "{% raw %}" + value + "{% endraw %}"
    return value


def resolve_commit(ref: str, what: str) -> str:
    """Return the commit SHA ``ref`` names; raise ValueError when it names no commit."""
    result = run(["git", "-C", str(REPO_ROOT), "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"])
    if result.returncode != 0:
        raise ValueError(f"{what} {ref!r} is not a commit")
    return result.stdout.strip()


def resolve_rule_commit(ref: str, subject: list[str], where: str) -> str:
    """Return the SHA of the commit that added a case's rule.

    Raises ValueError if that commit changed nothing the suite tests: a validate run
    from its parent would then have the rule on both sides.
    """
    sha = resolve_commit(ref, f"{where}: rule_added_in")
    changed = run(["git", "-C", str(REPO_ROOT), "diff", "--name-only", f"{sha}^", sha, "--", *subject])
    if changed.returncode != 0 or not changed.stdout.strip():
        raise ValueError(
            f"{where}: rule_added_in {ref!r} changed nothing the suite tests ({', '.join(subject)});"
            " name the commit that added the case's rule"
        )
    return sha


def check_edit_json_args(args: dict) -> None:
    """Raise ValueError for ``edit_json`` arguments the step cannot use."""
    unknown = sorted(set(args) - {"files", "keys", "values_matching", "set"})
    if (
        unknown
        or "set" not in args
        or not isinstance(args.get("files"), list)
        or not args["files"]
        or not (args.get("keys") or args.get("values_matching"))
    ):
        raise ValueError(
            f"edit_json needs 'files' (a list), 'set' and 'keys' and/or 'values_matching'; got {sorted(args)}"
        )
    if args.get("values_matching"):
        try:
            re.compile(args["values_matching"])
        except re.error as error:
            raise ValueError(f"edit_json: invalid values_matching {args['values_matching']!r}: {error}")


def edit_json(arm_dir: Path, args: dict) -> None:
    """Setup step: set chosen values in an arm's JSON files, such as the answer a case asks for.

    Rewrites the files it changes. Raises ValueError if a pattern in ``files`` changes
    nothing, ``values_matching`` matches nothing in one of them, or one of ``keys``
    exists in no file, so a typo cannot leave an answer in place.
    """
    keys = args.get("keys") or []
    pattern = re.compile(args["values_matching"]) if args.get("values_matching") else None
    found_keys: set[str] = set()
    for file_pattern in args["files"]:
        paths = sorted(path for path in arm_dir.glob(file_pattern) if path.is_file())
        if not paths:
            raise ValueError(f"edit_json: no files match {file_pattern!r}")
        changes = 0
        matches = 0
        for path in paths:
            data, file_keys, file_matches = replace_json_values(
                json.loads(path.read_text()), keys, pattern, args["set"]
            )
            if file_keys or file_matches:
                replace_file(path, json.dumps(data, indent=2, ensure_ascii=False) + "\n")
            changes += len(file_keys) + file_matches
            matches += file_matches
            found_keys |= file_keys
        if not changes:
            raise ValueError(
                f"edit_json: nothing in {file_pattern!r} matches the given keys or values_matching"
            )
        # Checked on its own: a found key must not hide a values_matching typo.
        if pattern and not matches:
            raise ValueError(
                f"edit_json: values_matching {args['values_matching']!r} matches nothing in {file_pattern!r}"
            )
    missing = sorted(set(keys) - found_keys)
    if missing:
        raise ValueError(f"edit_json: keys {missing} not found in {args['files']}")


def replace_json_values(
    data, keys: list[str], pattern: re.Pattern | None, value
) -> tuple[object, set[str], int]:
    """Set the dotted ``keys`` and every string matching ``pattern`` to ``value``.

    Returns the new data, the keys found and the number of strings ``pattern`` matched.
    """
    matches = 0
    found: set[str] = set()
    for key in keys:
        *parents, leaf = key.split(".")
        node = data
        for part in parents:
            node = node.get(part) if isinstance(node, dict) else None
        if isinstance(node, dict) and leaf in node:
            node[leaf] = value
            found.add(key)

    def replace_matching(node):
        nonlocal matches
        if isinstance(node, dict):
            return {name: replace_matching(child) for name, child in node.items()}
        if isinstance(node, list):
            return [replace_matching(child) for child in node]
        if isinstance(node, str) and pattern and pattern.search(node):
            matches += 1
            return value
        return node

    return replace_matching(data), found, matches


def replace_file(path: Path, content: str) -> None:
    """Replace ``path`` with a new file holding ``content``, leaving hard-linked copies unchanged."""
    path.unlink()
    path.write_text(content)


SETUP_STEPS = {"edit_json": SetupStep(check=check_edit_json_args, apply=edit_json)}


def check_setup_step(step, where: str) -> None:
    """Raise ValueError unless ``step`` is a one-key mapping naming a known step with valid arguments."""
    if not isinstance(step, dict) or len(step) != 1 or next(iter(step)) not in SETUP_STEPS:
        raise ValueError(
            f"{where} has an invalid setup step {step!r};"
            f" each step is a one-key mapping, one of {sorted(SETUP_STEPS)}"
        )
    ((name, args),) = step.items()
    try:
        SETUP_STEPS[name].check(args or {})
    except ValueError as error:
        raise ValueError(f"{where}: {error}") from None


def apply_setup(arm_dir: Path, steps: list[dict]) -> None:
    """Apply a case's setup steps to its arm, in order."""
    for step in steps:
        ((name, args),) = step.items()
        SETUP_STEPS[name].apply(arm_dir, args)


def read_subject(ref: str | None, paths: list[str]) -> dict[str, bytes]:
    """Return the subject files at commit ``ref`` (or in the working tree when None), by path.

    Paths that did not exist yet at ``ref`` are absent from the result.
    """
    if ref is None:
        return {name: (REPO_ROOT / name).read_bytes() for name in list_files(REPO_ROOT, paths)}
    listing = subprocess.run(
        ["git", "-C", str(REPO_ROOT), "ls-tree", "-r", "-z", ref, "--", *paths],
        capture_output=True,
        check=True,
    ).stdout.decode()
    files = {}
    for entry in filter(None, listing.split("\0")):
        meta, name = entry.split("\t", 1)
        # Only regular files: symlinks (120000) and submodules (160000) are not text an agent reads.
        if meta.split()[0] in ("100644", "100755"):
            files[name] = subprocess.run(
                ["git", "-C", str(REPO_ROOT), "show", f"{ref}:{name}"], capture_output=True, check=True
            ).stdout
    return files


def list_versions(suite: Suite, base_sha: str, full: bool) -> list[Version]:
    """Return the versions every case is asked with: main, working (if changed), baseline (if full)."""
    main_files = read_subject(base_sha, suite.subject)
    versions = [Version("main", main_files)]
    working_files = read_subject(None, suite.subject)
    # An unchanged working copy would only repeat main.
    if working_files != main_files:
        versions.append(Version("working", working_files))
    if full:
        versions.append(Version("baseline", None))
    return versions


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
            raise ValueError(f"'{' '.join(cmd[3:5])}' failed:\n{result.stderr.strip()}")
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


def apply_subject(arm_dir: Path, paths: list[str], files: dict[str, bytes] | None) -> None:
    """Replace the subject ``paths`` in ``arm_dir`` with ``files`` (None removes them)."""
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


def create_arm(arm_dir: Path, base_dir: Path, subject: list[str], files: dict[str, bytes] | None) -> Path:
    """Create the arm for one version: a copy of the base with that version of the subject.

    Creates ``arm_dir``; the base is left as it was.
    """
    # Hard links make an arm cost directory entries rather than another 260 MB tree.
    # Safe only because agents get read-only access and every edit (apply_subject,
    # setup steps) replaces a file instead of writing through its link.
    shutil.copytree(base_dir, arm_dir, symlinks=True, copy_function=os.link)
    apply_subject(arm_dir, subject, files)
    return arm_dir


class Workspace:
    """The temporary folder of one eval: exported commits, arms and promptfoo configs."""

    def __init__(self, root: Path):
        self.root = root
        self._bases: dict[str, Path] = {}

    def get_base(self, sha: str) -> Path:
        """Return the exported tree of commit ``sha``, exporting it on first use."""
        if sha not in self._bases:
            self._bases[sha] = prepare_base(sha, self.root / f"base-{sha[:12]}")
        return self._bases[sha]


class ClaudeRuntime:
    """Claude through the Agent SDK, isolated by the options of each call."""

    name = "claude"
    sdk_package = "@anthropic-ai/claude-agent-sdk"
    hook = "run-skill-eval"
    default_model: str | None = "claude-sonnet-4-6"

    def __init__(self, token_file: Path | None = None):
        self.token_file = token_file
        self._env: dict[str, str] = {}

    def start(self, sdk_modules: Path) -> None:
        """Read the token file, if one is set, so a bad file fails before any call."""
        self._env = read_claude_token_env(self.token_file)

    def stop(self) -> None:
        pass

    def get_env(self) -> dict[str, str]:
        return self._env

    def build_provider(self, label: str, arm: Path, suite: Suite, model: str | None) -> dict:
        config: dict = {
            "apiKeyRequired": False,
            "working_dir": str(arm),
            # The arm's own AGENTS.md, skills and .claude/ settings, never the user's.
            "setting_sources": ["project"],
            # Without an explicit list promptfoo allows Read/Grep/Glob/LS on any path, so the
            # agent could read the real checkout, other arms or past eval transcripts. With
            # none listed, Claude Code still reads inside working_dir and denies the rest.
            "custom_allowed_tools": [],
            # The agent only needs to read. Claude Code would still auto-approve read-only
            # shell commands (which can reach outside the arm) and offer the editing tools.
            "disallowed_tools": ["Bash", "Edit", "Write", "NotebookEdit", "WebFetch", "WebSearch"],
            # Login stays in the user's Claude home, so isolate per run instead: keep this
            # session out of ~/.claude/projects and keep the user's auto-memory out of it.
            "persist_session": False,
            "env": {"CLAUDE_CODE_DISABLE_AUTO_MEMORY": "1"},
            "output_format": {"type": "json_schema", "schema": suite.output_schema},
        }
        if model:
            config["model"] = model
        return {"id": "anthropic:claude-agent-sdk", "label": label, "config": config}


def read_claude_token_env(token_file: Path | None) -> dict[str, str]:
    """Return CLAUDE_CODE_OAUTH_TOKEN read from ``token_file``, or nothing when no file is set.

    The token goes only into the promptfoo subprocess environment, so it does
    not have to be exported for the whole (agent) session.
    """
    if token_file is None:
        return {}
    try:
        token = token_file.read_text().strip()
    except OSError as error:
        raise ValueError(f"cannot read SKILL_EVAL_CLAUDE_TOKEN_FILE ({token_file}): {error}")
    if not token:
        raise ValueError(f"SKILL_EVAL_CLAUDE_TOKEN_FILE ({token_file}) is empty.")
    return {"CLAUDE_CODE_OAUTH_TOKEN": token}


class CodexRuntime:
    """Codex through its SDK, isolated by a throwaway Codex home and user home."""

    name = "codex"
    sdk_package = "@openai/codex-sdk"
    hook = "run-skill-eval-codex"
    default_model: str | None = None

    def __init__(self):
        self.root: Path | None = None

    def start(self, sdk_modules: Path) -> None:
        """Create a throwaway Codex home and user home for every Codex call of this eval."""
        # Under .build, not /tmp: Codex refuses to create its sandbox launcher alias in /tmp.
        BUILD_DIR.mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="skill-eval-codex-", dir=BUILD_DIR))
        prepare_codex_home(self.root / "codex-home", sdk_modules)
        # Codex also loads skills from $HOME/.agents/skills, which CODEX_HOME does not cover.
        (self.root / "home").mkdir()

    def stop(self) -> None:
        if self.root:
            shutil.rmtree(self.root, ignore_errors=True)

    def get_env(self) -> dict[str, str]:
        return {}

    def build_provider(self, label: str, arm: Path, suite: Suite, model: str | None) -> dict:
        if self.root is None:
            raise RuntimeError("CodexRuntime.start must run before providers are built")
        config = {
            "approval_policy": "never",
            "cli_config": {"project_doc_max_bytes": CODEX_PROJECT_DOC_MAX_BYTES},
            # promptfoo starts Codex with a minimal environment plus these, so both homes
            # are replaced and the user's real ones are never read.
            "cli_env": {"CODEX_HOME": str(self.root / "codex-home"), "HOME": str(self.root / "home")},
            "network_access_enabled": False,
            "output_schema": suite.output_schema,
            # No sandbox_mode: the permission profile from prepare_codex_home decides what
            # Codex may read, and the legacy read-only sandbox lets it read the whole disk.
            # Arms are exported without .git so that history can't leak answers.
            "skip_git_repo_check": True,
            "web_search_mode": "disabled",
            "working_dir": str(arm),
        }
        if model:
            config["model"] = model
        # promptfoo detects Codex skill loads only from streamed events.
        if suite.skill:
            config["enable_streaming"] = True
        return {"id": "openai:codex-sdk", "label": label, "config": config, "transform": "JSON.parse(output)"}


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


RUNTIMES: dict[str, Callable[[Options], Runtime]] = {
    "claude": lambda options: ClaudeRuntime(options.claude_token_file),
    "codex": lambda options: CodexRuntime(),
}


def find_sdk_modules(runtime: Runtime) -> Path:
    """Locate the prek node_modules dir containing the runtime's agent SDK.

    promptfoo resolves providers from the eval config's directory. The caller
    symlinks this directory next to the generated config.

    Only the hook's own install root counts, never promptfoo's nested
    node_modules: promptfoo declares both SDKs as optional dependencies, so a
    prek env holds two copies of each, and its bundled Codex build ships a
    binary whose Developer ID certificate Apple has revoked, so macOS kills it on
    exec. Resolving by location rather than by version keeps the pins in
    .pre-commit-config.yaml the single source of truth.
    """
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
            if install_root.joinpath(*runtime.sdk_package.split("/"), "package.json").is_file():
                return install_root
    raise ValueError(
        f"promptfoo {PROMPTFOO_VERSION} with {runtime.sdk_package} not found. Run the eval via:\n"
        f"  prek run {runtime.hook} --hook-stage manual --all-files"
    )


def plan_runs(suite: Suite, base_sha: str, *, full: bool, validate: bool) -> list[Run]:
    """Group a suite's cases into promptfoo runs and pick the versions each run compares."""
    versions = list_versions(suite, base_sha, full)
    groups: dict[str, list[Case]] = {}
    for case in suite.cases:
        key = json.dumps([case.start_from, case.setup], sort_keys=True)
        groups.setdefault(key, []).append(case)
    runs = []
    for cases in groups.values():
        first = cases[0]
        runs.append(Run(versions, cases, first.start_from, first.setup))
        # Validate runs ask each case with the subject from just before its rule was added.
        if validate:
            for sha in sorted({case.rule_added_in for case in cases if case.rule_added_in}):
                before = Version(f"before {sha[:10]}", read_subject(f"{sha}^", suite.subject))
                matching = [case for case in cases if case.rule_added_in == sha]
                runs.append(Run([before], matching, first.start_from, first.setup))
    return runs


def build_providers(
    run_plan: Run,
    suite: Suite,
    runtime: Runtime,
    model: str | None,
    workspace: Workspace,
    base_sha: str,
    prefix: str,
) -> list[dict]:
    """Build one promptfoo provider per version, each with its own arm."""
    providers = []
    for version in run_plan.versions:
        base = workspace.get_base(run_plan.start_from or base_sha)
        arm = create_arm(
            workspace.root / f"{prefix}-{slugify(version.label)}", base, suite.subject, version.files
        )
        apply_setup(arm, run_plan.setup)
        providers.append(runtime.build_provider(version.label, arm, suite, model))
    return providers


def build_promptfoo_config(run_plan: Run, providers: list[dict]) -> dict:
    return {
        "prompts": [PROMPT],
        "providers": providers,
        "defaultTest": {"options": {"disableVarExpansion": True}},
        "tests": [case.test for case in run_plan.cases],
    }


def run_promptfoo(
    config: dict, config_path: Path, results_file: Path, args: list[str], env: dict[str, str]
) -> tuple[int, list[dict]]:
    """Run ``promptfoo eval`` on ``config``; return its exit code and the results it wrote."""
    config_path.write_text(json.dumps(config, indent=2))
    result = subprocess.run(
        ["promptfoo", "eval", "-c", str(config_path), "--output", str(results_file), *args],
        check=False,
        env=env,
    )
    return result.returncode, read_results(results_file)


def read_results(results_file: Path) -> list[dict]:
    try:
        return json.loads(results_file.read_text())["results"]["results"]
    except (OSError, KeyError, ValueError):
        return []


def slugify(label: str) -> str:
    return re.sub(r"[^A-Za-z0-9]+", "-", label).strip("-")


def find_call_error(result: dict) -> str | None:
    """Return why a call produced no answer to grade, or None when it answered."""
    response = result.get("response")
    # No response at all: promptfoo failed before calling the model, such as while
    # rendering the prompt. Its message is then on the result itself.
    if not response:
        return str(result.get("error") or "no response")
    return response.get("error")


def get_metric_results(result: dict) -> dict[str, bool]:
    """Return, for each metric the case's checks name, whether all of its checks passed."""
    metrics: dict[str, bool] = {}
    for check in (result.get("gradingResult") or {}).get("componentResults") or []:
        metric = (check.get("assertion") or {}).get("metric")
        if metric:
            metrics[metric] = metrics.get(metric, True) and bool(check.get("pass"))
    return metrics


def is_reported_file(path: str) -> bool:
    """Return whether the results table reports how often the agent saw ``path``.

    Not the root AGENTS.md, which the runtime loads when the session starts, and not a
    SKILL.md, which it loads with its skill: seeing them says nothing, and the skill-used
    check covers the skill load.
    """
    return path != ROOT_AGENTS_MD and Path(path).name != "SKILL.md"


def is_nested_agents_md(path: str) -> bool:
    return path != ROOT_AGENTS_MD and Path(path).name == "AGENTS.md"


def find_read_files(result: dict, paths: list[str]) -> set[str]:
    """Return which of ``paths`` were in the agent's context, from the tool calls its runtime recorded.

    A file counts when the agent opened it. A nested AGENTS.md also counts when Claude
    opened any file in its folder or below: Claude Code then adds it to the context
    without opening it. Codex loads AGENTS.md files only between the project root and
    its working folder, which is the root, so a nested one counts only when opened.
    """
    response = result.get("response") or {}
    # Claude records each Read call with its absolute path, which may go through the arm's
    # .claude/skills relay links; the arm still exists while results are summarised.
    read = [
        os.path.realpath(str((call.get("input") or {}).get("file_path", "")))
        for call in (response.get("metadata") or {}).get("toolCalls") or []
        if call.get("name") == "Read"
    ]
    # Codex reads through shell commands, which only its raw response holds.
    try:
        items = json.loads(response.get("raw") or "{}").get("items") or []
    except (TypeError, ValueError, AttributeError):
        items = []
    commands = [str(item.get("command", "")) for item in items if item.get("type") == "command_execution"]
    return {
        path
        for path in paths
        if any(text.endswith(f"/{path}") for text in read)
        or any(path in text for text in commands)
        or (is_nested_agents_md(path) and any(f"/{Path(path).parent}/" in text for text in read))
    }


def compute_pass_hat_k(answered: int, passed: int, k: int) -> float:
    """Estimate the chance that k runs all pass, from ``passed`` of ``answered`` runs (τ-bench)."""
    return comb(passed, k) / comb(answered, k)


def compute_pass_at_k(answered: int, passed: int, k: int) -> float:
    """Estimate the chance that at least one of k runs passes (Chen et al. 2021)."""
    return 1 - comb(answered - passed, k) / comb(answered, k)


def compute_column_average(tallies: list[Tally], k: int, estimate: Callable[[int, int, int], float]) -> str:
    """Return ``estimate`` averaged over a column's cases, or "-" if a case has fewer than k answers."""
    if not tallies or any(tally.answered < k for tally in tallies):
        return "-"
    return f"{sum(estimate(t.answered, t.passed, k) for t in tallies) / len(tallies):.2f}"


def format_summary(outcomes: list[RunOutcome], read_paths: list[str], repeat: int) -> str:
    """Return the results table: one row per case and one column per version, then figures per column."""
    labels = list(dict.fromkeys(version.label for o in outcomes for version in o.run.versions))
    cells: dict[str, dict[str, Tally]] = defaultdict(lambda: defaultdict(Tally))
    metrics: dict[str, dict[str, Tally]] = defaultdict(lambda: defaultdict(Tally))
    reads: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    answered: dict[str, int] = defaultdict(int)
    errors: dict[str, int] = defaultdict(int)
    tools: dict[str, int] = defaultdict(int)
    cost = 0.0
    calls = 0
    for outcome in outcomes:
        for result in outcome.results:
            label = result["provider"]["label"]
            cell = cells[result.get("testCase", {}).get("description") or "(no description)"][label]
            error = find_call_error(result)
            # A call that never answered (such as at a usage limit) is shown as "+N err",
            # so it is not mistaken for a wrong answer.
            if error:
                cell.errors += 1
                errors[str(error).splitlines()[0][:200]] += 1
            else:
                cell.passed += bool(result.get("success"))
                cell.answered += 1
                answered[label] += 1
                for metric, passed in get_metric_results(result).items():
                    metrics[metric][label].passed += passed
                    metrics[metric][label].answered += 1
                for path in find_read_files(result, read_paths):
                    reads[path][label] += 1
            for call in ((result.get("response") or {}).get("metadata") or {}).get("toolCalls") or []:
                tools[call.get("name", "?")] += 1
            cost += (result.get("response") or {}).get("cost") or 0
            calls += 1

    rows: list[tuple[str, list[str]]] = []
    for description, row in cells.items():
        texts = []
        for label in labels:
            tally = row.get(label, Tally())
            text = f"{tally.passed}/{tally.answered}" if tally.answered or tally.errors else "-"
            texts.append(text + (f" +{tally.errors} err" if tally.errors else ""))
        rows.append((description, texts))

    def column_tallies(label: str) -> list[Tally]:
        return [row[label] for row in cells.values() if label in row]

    for k in sorted({1, repeat}):
        rows.append(
            (
                f"pass^{k}",
                [compute_column_average(column_tallies(label), k, compute_pass_hat_k) for label in labels],
            )
        )
    if repeat > 1:
        rows.append(
            (
                f"pass@{repeat}",
                [
                    compute_column_average(column_tallies(label), repeat, compute_pass_at_k)
                    for label in labels
                ],
            )
        )
    for metric, row in sorted(metrics.items()):
        rows.append(
            (
                f"metric {metric}",
                [f"{row[label].passed}/{row[label].answered}" if label in row else "-" for label in labels],
            )
        )
    for path in read_paths:
        rows.append(
            (
                f"{'in context' if is_nested_agents_md(path) else 'read'} {path}",
                [f"{reads[path][label]}/{answered[label]}" if answered[label] else "-" for label in labels],
            )
        )

    width = max([len(name) for name, _ in rows] + [4])
    lines = ["case".ljust(width) + "".join(f"  {label:>18}" for label in labels)]
    lines += [name.ljust(width) + "".join(f"  {text:>18}" for text in texts) for name, texts in rows]
    lines.append(f"{calls} calls, total cost ${cost:.2f}")
    if tools:
        lines.append("tool calls: " + ", ".join(f"{name} {count}" for name, count in sorted(tools.items())))
    lines += [f"{count} x provider error: {message}" for message, count in errors.items()]
    return "\n".join(lines)


def count_planned_answers(outcomes: list[RunOutcome], repeat: int) -> int:
    """Count the answers a complete run gets: every case, from every version, ``repeat`` times."""
    return sum(len(o.run.cases) * len(o.run.versions) * repeat for o in outcomes)


def count_answers(outcomes: list[RunOutcome]) -> int:
    """Count calls that produced an answer to grade, right or wrong."""
    return sum(1 for o in outcomes for result in o.results if not find_call_error(result))


def record_hash_if_complete(suite: Suite, suite_hash: str, outcomes: list[RunOutcome], repeat: int) -> None:
    """Record ``suite_hash`` only if every planned case got an answer from every version.

    Right and wrong answers both count: the hash marks that the suite was run on this
    content, not that it passed. A run with fewer or more answers than planned (provider
    errors, a --filter* flag, a --repeat flag instead of EVAL_REPEAT) or one where
    promptfoo itself failed records nothing.
    """
    planned = count_planned_answers(outcomes, repeat)
    answered = count_answers(outcomes)
    # promptfoo exits 100 when checks failed, which still completes the run.
    failed = [o.returncode for o in outcomes if o.returncode not in (0, 100)]
    if failed:
        print(
            f"promptfoo exited with code {failed[0]}, so the hash is not recorded. Fix the error above and rerun."
        )
    elif answered > planned:
        print(
            f"{answered} answers arrived but {planned} were planned, so the hash is not recorded."
            " Set EVAL_REPEAT instead of passing --repeat."
        )
    elif planned and answered == planned:
        hash_file = suite.directory / HASH_FILE_NAME
        write_recorded_hash(suite_hash, hash_file)
        print(f"Recorded eval run in {hash_file.relative_to(REPO_ROOT)}. Commit it with your change.")
    else:
        print(
            f"{answered} of {planned} planned answers arrived, so the hash is not recorded."
            " Fix the errors above and rerun the whole suite (no --filter*)."
        )


def combine_returncodes(returncodes: list[int]) -> int:
    """Return the first real failure, else 100 if any assertion failed, else 0."""
    # promptfoo exits 100 when some assertions failed: the eval still completed.
    failures = [code for code in returncodes if code not in (0, 100)]
    if failures:
        return failures[0]
    return 100 if 100 in returncodes else 0


def run_suite(
    suite: Suite,
    *,
    options: Options,
    runtime: Runtime,
    model: str | None,
    base_sha: str,
    workspace: Workspace,
    env: dict[str, str],
) -> int:
    """Run every planned promptfoo invocation of ``suite``; record its hash if the run was complete."""
    # Hash before building arms so edits made mid-run aren't recorded as tested.
    suite_hash = compute_suite_hash(suite.directory, SUITES_DIR, REPO_ROOT)
    runs = plan_runs(suite, base_sha, full=options.full, validate=options.validate)
    read_paths = [name for name in list_files(REPO_ROOT, suite.subject) if is_reported_file(name)]
    results_dir = RESULTS_DIR / suite.name
    results_dir.mkdir(parents=True, exist_ok=True)
    for stale in results_dir.glob("run-*.json"):
        stale.unlink()
    promptfoo_args = [
        *options.promptfoo_args,
        *(["--repeat", str(options.repeat)] if options.repeat > 1 else []),
    ]

    print(
        f"Suite {suite.name}: tests {', '.join(suite.subject)}; runtime {runtime.name}; model {model or 'default'}",
        flush=True,
    )
    outcomes = []
    for index, run_plan in enumerate(runs, start=1):
        print(
            f"  Run {index}/{len(runs)}: {', '.join(v.label for v in run_plan.versions)};"
            f" from {(run_plan.start_from or base_sha)[:10]}, {len(run_plan.setup)} setup step(s);"
            f" {len(run_plan.cases)} case(s)",
            flush=True,
        )
        prefix = f"{slugify(suite.name)}-{index}"
        providers = build_providers(run_plan, suite, runtime, model, workspace, base_sha, prefix)
        returncode, results = run_promptfoo(
            build_promptfoo_config(run_plan, providers),
            workspace.root / f"{prefix}-promptfooconfig.json",
            results_dir / f"run-{index}.json",
            promptfoo_args,
            env,
        )
        outcomes.append(RunOutcome(run_plan, returncode, results))

    print()
    print(format_summary(outcomes, read_paths, options.repeat))
    print(f"Results: {results_dir.relative_to(REPO_ROOT)}/")
    record_hash_if_complete(suite, suite_hash, outcomes, options.repeat)
    return combine_returncodes([o.returncode for o in outcomes])


def resolve_base_commit() -> tuple[str, str]:
    """Return the branch the subject is compared against (``main`` if present) and its commit."""
    branch = "main"
    if run(["git", "-C", str(REPO_ROOT), "rev-parse", "--verify", "--quiet", "main"]).returncode != 0:
        branch = run(["git", "-C", str(REPO_ROOT), "rev-parse", "--abbrev-ref", "HEAD"]).stdout.strip()
        print(f"Warning: 'main' not found, using current branch '{branch}' as base")
    return branch, resolve_commit(branch, "base branch")


def main() -> int:
    try:
        options = read_options(sys.argv[1:], os.environ)
        suites = load_suites(SUITES_DIR, options.suite)
    except ValueError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    if not suites:
        print(
            "No suite's subject or cases changed since its last run, so there is nothing to run."
            " Use SUITE=<name> or SUITE=all to run anyway."
        )
        return 0

    runtime = RUNTIMES[options.runtime](options)
    model = options.model or runtime.default_model
    PROMPTFOO_STATE_DIR.mkdir(parents=True, exist_ok=True)
    workspace = Workspace(Path(tempfile.mkdtemp()))
    try:
        sdk_modules = find_sdk_modules(runtime)
        # promptfoo resolves the selected agent SDK from the config directory.
        (workspace.root / "node_modules").symlink_to(sdk_modules)
        runtime.start(sdk_modules)
        branch, base_sha = resolve_base_commit()
        print(f"Comparing with {branch} ({base_sha[:10]})")
        env = {**os.environ, "PROMPTFOO_CONFIG_DIR": str(PROMPTFOO_STATE_DIR), **runtime.get_env()}
        returncodes = [
            run_suite(
                suite,
                options=options,
                runtime=runtime,
                model=model,
                base_sha=base_sha,
                workspace=workspace,
                env=env,
            )
            for suite in suites
        ]
    except ValueError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    finally:
        shutil.rmtree(workspace.root, ignore_errors=True)
        runtime.stop()

    print(
        f"View results: PROMPTFOO_CONFIG_DIR={PROMPTFOO_STATE_DIR.relative_to(REPO_ROOT)} npx promptfoo@{PROMPTFOO_VERSION} view"
    )
    return combine_returncodes(returncodes)


if __name__ == "__main__":
    raise SystemExit(main())

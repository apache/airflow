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
"""promptfoo, which asks the agents the cases: its pinned version, config, command and results."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import TYPE_CHECKING

from eval_harness import repo
from eval_harness.exceptions import EvalSetupError
from eval_harness.repo import run

if TYPE_CHECKING:
    from eval_harness.runtimes import Runtime
    from eval_harness.suites import Run, Suite

PROMPTFOO_VERSION = "0.121.17"
# Every case gives the agent its task in the ``request`` variable.
PROMPT = "{{request}}"
# promptfoo's history, kept between runs for its viewer.
PROMPTFOO_STATE_DIR = repo.BUILD_DIR / "promptfoo"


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
    raise EvalSetupError(
        f"promptfoo {PROMPTFOO_VERSION} with {runtime.sdk_package} not found. Run the eval via:\n"
        f"  prek run {runtime.hook} --hook-stage manual --all-files"
    )


def build_promptfoo_config(run_plan: Run, providers: list[dict], suite: Suite) -> dict:
    default_test: dict = {"options": {"disableVarExpansion": True}}
    if suite.skill:
        default_test["assert"] = [{"type": "skill-used", "value": suite.skill}]
    return {
        "prompts": [PROMPT],
        "providers": providers,
        "defaultTest": default_test,
        "tests": [case.test for case in run_plan.cases],
    }


def build_promptfoo_command(config_path: Path, results_file: Path, args: list[str]) -> list[str]:
    """Return the ``promptfoo eval`` command for one run, with the user's promptfoo ``args`` last."""
    # --no-cache: an answer must come from this run's agent, never from promptfoo's
    # response cache of an earlier run.
    return ["promptfoo", "eval", "-c", str(config_path), "--output", str(results_file), "--no-cache", *args]


def count_provider_errors(results_file: Path) -> int:
    """Count results whose provider call errored (as opposed to failing an assertion)."""
    try:
        results = json.loads(results_file.read_text())["results"]["results"]
    except (OSError, KeyError, ValueError):
        return 0
    return sum(1 for r in results if (r.get("response") or {}).get("error"))


def combine_returncodes(returncodes: list[int]) -> int:
    """Return the first real failure, else 100 if any assertion failed, else 0."""
    # promptfoo exits 100 when some assertions failed: the eval still completed.
    failures = [code for code in returncodes if code not in (0, 100)]
    if failures:
        return failures[0]
    return 100 if 100 in returncodes else 0

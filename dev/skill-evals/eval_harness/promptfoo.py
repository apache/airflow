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
"""The pinned promptfoo: where its state lives, finding the agent SDKs next to it, reading its report."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

from eval_harness import repo
from eval_harness.exceptions import EvalSetupError
from eval_harness.repo import run
from eval_harness.runtimes import SDK_PACKAGES

PROMPTFOO_VERSION = "0.121.17"


# Tool state lives under .build (repo-scoped, established cleanup culture);
# per-run reports go to files/ per the AGENTS.md output convention.
PROMPTFOO_STATE_DIR = repo.REPO_ROOT / ".build" / "promptfoo"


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
    raise EvalSetupError(
        f"promptfoo {PROMPTFOO_VERSION} with {sdk_package} not found. Run the eval via:\n"
        f"  prek run {hook} --hook-stage manual --all-files"
    )


def count_provider_errors(results_file: Path) -> int:
    """Count results whose provider call errored (as opposed to failing an assertion)."""
    try:
        results = json.loads(results_file.read_text())["results"]["results"]
    except (OSError, KeyError, ValueError):
        return 0
    return sum(1 for r in results if (r.get("response") or {}).get("error"))

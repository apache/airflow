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
from types import SimpleNamespace

import pytest
from eval_harness import promptfoo, runtimes
from eval_harness.exceptions import EvalSetupError

RUNTIME_NAMES = ["claude", "codex"]


def test_build_promptfoo_command_never_reads_the_response_cache(tmp_path):
    command = promptfoo.build_promptfoo_command(
        tmp_path / "config.json", tmp_path / "results.json", ["--repeat", "3"]
    )

    assert command == [
        "promptfoo",
        "eval",
        "-c",
        str(tmp_path / "config.json"),
        "--output",
        str(tmp_path / "results.json"),
        "--no-cache",
        "--repeat",
        "3",
    ]


@pytest.fixture
def promptfoo_layout(monkeypatch, tmp_path):
    """Build a prek-style node env and return an SDK installer for either location.

    ``install_root`` mirrors a package listed in the hook's
    additional_dependencies; ``bundled`` mirrors promptfoo's own optional
    dependency, nested inside its package.
    """
    install_root = tmp_path / "node_modules"
    package = install_root / "promptfoo"
    bundled = package / "node_modules"
    package.mkdir(parents=True)
    (package / "package.json").write_text("{}")
    promptfoo_bin = package / "promptfoo"
    promptfoo_bin.touch()
    monkeypatch.setattr(promptfoo.shutil, "which", lambda _: str(promptfoo_bin))
    monkeypatch.setattr(
        promptfoo,
        "run",
        lambda *args, **kwargs: SimpleNamespace(stdout=f"{promptfoo.PROMPTFOO_VERSION}\n"),
    )

    def install(location: Path, name: str) -> None:
        sdk = location.joinpath(*runtimes.RUNTIMES[name].sdk_package.split("/"))
        sdk.mkdir(parents=True)
        (sdk / "package.json").write_text('{"version": "1.2.3"}')

    return SimpleNamespace(install_root=install_root, bundled=bundled, install=install)


@pytest.mark.parametrize("name", RUNTIME_NAMES)
def test_find_sdk_modules_resolves_the_hook_installed_copy(promptfoo_layout, name):
    promptfoo_layout.install(promptfoo_layout.install_root, name)

    assert promptfoo.find_sdk_modules(runtimes.RUNTIMES[name]()) == promptfoo_layout.install_root


@pytest.mark.parametrize("name", RUNTIME_NAMES)
def test_find_sdk_modules_ignores_the_copy_bundled_with_promptfoo(promptfoo_layout, name):
    promptfoo_layout.install(promptfoo_layout.bundled, name)

    with pytest.raises(EvalSetupError, match="Run the eval via"):
        promptfoo.find_sdk_modules(runtimes.RUNTIMES[name]())


def test_find_sdk_modules_requires_the_selected_runtimes_sdk(promptfoo_layout):
    promptfoo_layout.install(promptfoo_layout.install_root, "claude")

    with pytest.raises(EvalSetupError, match="run-skill-eval-codex"):
        promptfoo.find_sdk_modules(runtimes.CodexRuntime())


def test_find_sdk_modules_runs_version_check_with_repo_local_config(monkeypatch, promptfoo_layout):
    promptfoo_layout.install(promptfoo_layout.install_root, "claude")
    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(kwargs)
        return SimpleNamespace(stdout=f"{promptfoo.PROMPTFOO_VERSION}\n")

    monkeypatch.setattr(promptfoo, "run", fake_run)

    promptfoo.find_sdk_modules(runtimes.ClaudeRuntime())

    assert calls[0]["env"]["PROMPTFOO_CONFIG_DIR"] == str(promptfoo.PROMPTFOO_STATE_DIR)


@pytest.mark.parametrize(
    ("returncodes", "expected"),
    [([0, 0], 0), ([0, 100], 100), ([100, 1], 1), ([2, 100], 2)],
    ids=["passed", "assertions-failed", "error-after-failures", "first-error"],
)
def test_combine_returncodes(returncodes, expected):
    assert promptfoo.combine_returncodes(returncodes) == expected

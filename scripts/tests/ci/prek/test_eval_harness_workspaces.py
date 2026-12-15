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

import subprocess
from types import SimpleNamespace

import pytest
from eval_harness import repo, workspaces
from eval_harness.exceptions import EvalSetupError


@pytest.fixture
def source_repo(monkeypatch, tmp_path):
    """A repo tracking AGENTS.md and a CLAUDE.md symlink, plus a global post-checkout hook."""
    hooks = tmp_path / "hooks"
    hooks.mkdir()
    marker = tmp_path / "hook-ran"
    hook = hooks / "post-checkout"
    hook.write_text(f"#!/bin/sh\ntouch {marker}\n")
    hook.chmod(0o755)
    global_config = tmp_path / "gitconfig"
    global_config.write_text(f"[core]\n\thooksPath = {hooks}\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(global_config))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")

    repo_path = tmp_path / "repo"
    repo_path.mkdir()

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo_path), *args], check=True, capture_output=True, text=True
        ).stdout.strip()

    git("init", "--quiet")
    (repo_path / "AGENTS.md").write_text("main guidance\n")
    (repo_path / "CLAUDE.md").symlink_to("AGENTS.md")
    git("add", "-A")
    git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "--quiet", "-m", "init")
    monkeypatch.setattr(repo, "REPO_ROOT", repo_path)
    return SimpleNamespace(path=repo_path, sha=git("rev-parse", "HEAD"), marker=marker)


def test_create_arm_checks_out_base_without_touching_source_repo(source_repo, tmp_path):
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    agents_file = tmp_path / "working-agents.md"
    agents_file.write_text("working guidance\n")

    arm = workspaces.create_arm(work_dir, "working", source_repo.sha, agents_file)

    head = subprocess.run(
        ["git", "-C", str(arm), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()
    assert head == source_repo.sha
    assert (arm / "AGENTS.md").read_text() == "working guidance\n"
    assert not (arm / "CLAUDE.md").exists()
    assert not (arm / "CLAUDE.md").is_symlink()
    assert not (source_repo.path / ".git" / "worktrees").exists()
    assert not source_repo.marker.exists()


def test_create_arm_baseline_has_no_guidance(source_repo, tmp_path):
    work_dir = tmp_path / "work"
    work_dir.mkdir()

    arm = workspaces.create_arm(work_dir, "baseline", source_repo.sha, None)

    assert not (arm / "AGENTS.md").exists()
    assert not (arm / "CLAUDE.md").is_symlink()


def test_create_arm_reports_a_failed_git_command(monkeypatch, tmp_path):
    monkeypatch.setattr(
        workspaces,
        "run",
        lambda cmd: SimpleNamespace(returncode=128, stdout="", stderr="fatal: no such repo\n"),
    )

    with pytest.raises(
        EvalSetupError,
        match=r"(?s)'git clone --quiet --shared \.\.\.' failed for arm 'main':\nfatal: no such repo$",
    ):
        workspaces.create_arm(tmp_path, "main", "abc123", None)

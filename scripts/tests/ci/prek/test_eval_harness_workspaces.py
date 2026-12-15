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


@pytest.fixture
def source_repo(monkeypatch, tmp_path):
    """A repo with the eval's own files, guidance at several levels and an export-ignored folder."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    repo_path = tmp_path / "repo"

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo_path), *args], check=True, capture_output=True, text=True
        ).stdout.strip()

    files = {
        "AGENTS.md": "main guidance\n",
        "providers/AGENTS.md": "provider guidance\n",
        ".agents/skills/demo/SKILL.md": "main skill\n",
        ".agents/skills/other/SKILL.md": "other skill\n",
        "dev/skill-evals/cases/newsfragment.yaml": "expected answers\n",
        "dev/other.py": "kept\n",
        "docs/rules.md": "full rules\n",
        ".gitattributes": "docs export-ignore\n",
    }
    for name, content in files.items():
        (repo_path / name).parent.mkdir(parents=True, exist_ok=True)
        (repo_path / name).write_text(content)
    git("init", "--quiet")
    git("add", "-A")
    git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "--quiet", "-m", "init")
    monkeypatch.setattr(repo, "REPO_ROOT", repo_path)
    return SimpleNamespace(path=repo_path, sha=git("rev-parse", "HEAD"))


def test_export_tree_leaves_out_excluded_files_and_git_history(source_repo, tmp_path):
    index_before = (source_repo.path / ".git" / "index").read_bytes()

    excluded = workspaces.export_tree(source_repo.sha, tmp_path / "base", ["/dev/skill-evals/", "/AGENTS.md"])

    base = tmp_path / "base"
    assert excluded == ["AGENTS.md", "dev/skill-evals/cases/newsfragment.yaml"]
    assert not (base / "AGENTS.md").exists()
    assert not (base / "dev" / "skill-evals").exists()
    assert (base / "providers" / "AGENTS.md").read_text() == "provider guidance\n"
    assert (base / "dev" / "other.py").read_text() == "kept\n"
    assert (base / "docs" / "rules.md").read_text() == "full rules\n"
    assert not (base / ".git").exists()
    assert not (tmp_path / "base.index").exists()
    assert (source_repo.path / ".git" / "index").read_bytes() == index_before


def test_export_tree_ignores_the_checkouts_own_changes_to_excluded_files(source_repo, tmp_path):
    cases = source_repo.path / "dev" / "skill-evals" / "cases" / "newsfragment.yaml"
    cases.write_text("answers changed on a branch\n")
    subprocess.run(
        ["git", "-C", str(source_repo.path), "-c", "user.name=t", "-c", "user.email=t@example.com"]
        + ["commit", "--quiet", "--all", "-m", "change the cases"],
        check=True,
    )
    cases.write_text("answers still being edited\n")

    excluded = workspaces.export_tree(source_repo.sha, tmp_path / "base", ["/dev/skill-evals/"])

    assert excluded == ["dev/skill-evals/cases/newsfragment.yaml"]
    assert not (tmp_path / "base" / "dev" / "skill-evals").exists()
    assert cases.read_text() == "answers still being edited\n"


def test_export_tree_works_with_a_read_only_git_dir(source_repo, tmp_path):
    git_dir = source_repo.path / ".git"
    modes = {path: path.stat().st_mode for path in [git_dir, *git_dir.rglob("*")]}
    for path in modes:
        path.chmod(modes[path] & ~0o222)
    try:
        workspaces.export_tree(source_repo.sha, tmp_path / "base", [])
    finally:
        for path, mode in modes.items():
            path.chmod(mode)

    assert (tmp_path / "base" / "AGENTS.md").read_text() == "main guidance\n"


@pytest.mark.parametrize(
    ("skill_name", "skill_files"),
    [
        pytest.param(None, {"demo", "other"}, id="agents-md"),
        pytest.param("demo", {"other"}, id="skill"),
    ],
)
def test_prepare_base_leaves_out_the_eval_and_what_each_arm_writes(
    source_repo, tmp_path, skill_name, skill_files
):
    base = workspaces.prepare_base(source_repo.sha, tmp_path / "base", skill_name)

    assert not (base / "dev" / "skill-evals").exists()
    assert not (base / "AGENTS.md").exists()
    assert (base / "providers" / "AGENTS.md").exists()
    assert {p.parent.name for p in (base / ".agents" / "skills").glob("*/SKILL.md")} == skill_files


def test_create_arm_writes_the_guidance_as_new_files_and_links_the_rest(source_repo, tmp_path):
    base = workspaces.prepare_base(source_repo.sha, tmp_path / "base", "demo")
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    agents_file = tmp_path / "working-agents.md"
    agents_file.write_text("working guidance\n")
    skill_file = tmp_path / "working-skill.md"
    skill_file.write_text("working skill\n")

    arm = workspaces.create_arm(work_dir, "working", base, agents_file, "demo", skill_file)

    assert (arm / "AGENTS.md").read_text() == "working guidance\n"
    assert (arm / ".agents" / "skills" / "demo" / "SKILL.md").read_text() == "working skill\n"
    assert not (base / "AGENTS.md").exists()
    assert not (base / ".agents" / "skills" / "demo" / "SKILL.md").exists()
    assert (arm / "dev" / "other.py").stat().st_ino == (base / "dev" / "other.py").stat().st_ino


def test_create_arm_baseline_has_no_root_guidance(source_repo, tmp_path):
    base = workspaces.prepare_base(source_repo.sha, tmp_path / "base")
    work_dir = tmp_path / "work"
    work_dir.mkdir()

    arm = workspaces.create_arm(work_dir, "baseline", base, None)

    assert not (arm / "AGENTS.md").exists()
    assert not (arm / "dev" / "skill-evals").exists()

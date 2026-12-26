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

from eval_harness import guidance, workspaces


def test_export_tree_leaves_out_excluded_files_and_git_history(source_repo, tmp_path):
    index_before = (source_repo.path / ".git" / "index").read_bytes()

    excluded = workspaces.export_tree(source_repo.sha, tmp_path / "base", ["/dev/skill-evals/", "/AGENTS.md"])

    base = tmp_path / "base"
    assert excluded == [
        "AGENTS.md",
        "dev/skill-evals/suites/agents-md/cases.yaml",
        "dev/skill-evals/suites/agents-md/schema.json",
        "dev/skill-evals/suites/demo/cases.yaml",
        "dev/skill-evals/suites/demo/schema.json",
    ]
    assert not (base / "AGENTS.md").exists()
    assert not (base / "dev" / "skill-evals").exists()
    assert (base / "providers" / "AGENTS.md").read_text() == "provider guidance\n"
    assert (base / "dev" / "other.py").read_text() == "kept\n"
    assert (base / "docs" / "rules.md").read_text() == "full rules\n"
    assert not (base / ".git").exists()
    assert not (tmp_path / "base.index").exists()
    assert (source_repo.path / ".git" / "index").read_bytes() == index_before


def test_export_tree_ignores_the_checkouts_own_changes_to_excluded_files(source_repo, tmp_path):
    cases = source_repo.suites / "agents-md" / "cases.yaml"
    cases.write_text("answers changed on a branch\n")
    subprocess.run(
        ["git", "-C", str(source_repo.path), "-c", "user.name=t", "-c", "user.email=t@example.com"]
        + ["commit", "--quiet", "--all", "-m", "change the cases"],
        check=True,
    )
    cases.write_text("answers still being edited\n")

    excluded = workspaces.export_tree(source_repo.sha, tmp_path / "base", ["/dev/skill-evals/"])

    assert "dev/skill-evals/suites/agents-md/cases.yaml" in excluded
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


def test_eval_folder_base_leaves_out_guidance_the_eval_and_the_case_files(source_repo, tmp_path):
    folder = workspaces.EvalFolder(tmp_path / "eval", source_repo.sha)
    (tmp_path / "eval").mkdir()

    base = folder.get_base(("/docs/answer.json",))

    assert sorted(str(p.relative_to(base)) for p in base.rglob("*") if not p.is_dir()) == [
        ".gitattributes",
        ".gitignore",
        "dev/other.py",
        "docs/rules.md",
    ]
    assert folder.get_base(("/docs/answer.json",)) == base
    assert folder.get_base(()) != base
    assert (folder.get_base(()) / "docs" / "answer.json").exists()


def test_create_workspace_writes_the_guidance_as_new_files_and_links_the_rest(source_repo, tmp_path):
    (tmp_path / "eval").mkdir()
    base = workspaces.EvalFolder(tmp_path / "eval", source_repo.sha).get_base(())
    main_guidance = guidance.read_guidance(source_repo.sha)

    workspace = workspaces.create_workspace(tmp_path / "eval" / "main", base, main_guidance)

    assert (workspace / "AGENTS.md").read_text() == "main guidance\n"
    assert (workspace / "providers" / "AGENTS.md").read_text() == "provider guidance\n"
    assert (workspace / ".claude/skills/demo/SKILL.md").read_text() == "main skill\n"
    assert (workspace / ".claude/skills/demo").is_symlink()
    assert (workspace / ".agents/skills/demo/run.sh").stat().st_mode & 0o111
    assert not (base / "AGENTS.md").exists()
    assert (workspace / "dev" / "other.py").stat().st_ino == (base / "dev" / "other.py").stat().st_ino

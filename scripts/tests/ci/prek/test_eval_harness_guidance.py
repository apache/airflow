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

import pytest
from eval_harness import guidance, suites


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        pytest.param("AGENTS.md", True, id="root-agents-md"),
        pytest.param("providers/amazon/AGENTS.md", True, id="nested-agents-md"),
        pytest.param(".agents/skills/demo/locales/xx.md", True, id="skill-file"),
        pytest.param(".claude/skills/demo", True, id="claude-link"),
        pytest.param(".github/skills/demo", True, id="github-link"),
        pytest.param("dev/skill-evals/AGENTS.md", False, id="eval-folder"),
        pytest.param("docs/AGENTS.txt", False, id="other-name"),
        pytest.param(".agents/other/x.md", False, id="outside-skills"),
    ],
)
def test_is_guidance(path, expected):
    assert guidance.is_guidance(path) is expected


def test_read_guidance_at_a_commit_keeps_modes_and_link_targets(source_repo):
    found = guidance.read_guidance(source_repo.sha)

    file = guidance.GuidanceFile
    assert found == {
        "AGENTS.md": file("100644", b"main guidance\n"),
        "providers/AGENTS.md": file("100644", b"provider guidance\n"),
        ".agents/skills/demo/SKILL.md": file("100644", b"main skill\n"),
        ".agents/skills/demo/run.sh": file("100755", b"#!/bin/sh\n"),
        ".agents/skills/other/SKILL.md": file("100644", b"other skill\n"),
        ".claude/skills/demo": file("120000", b"../../.agents/skills/demo"),
        ".github/skills/demo": file("120000", b"../../.agents/skills/demo"),
    }


def test_read_guidance_of_the_checkout_sees_what_a_commit_would(source_repo):
    repo = source_repo.path
    (repo / "AGENTS.md").write_text("working guidance\n")
    (repo / ".agents/skills/demo/new.md").write_text("untracked\n")
    (repo / ".agents/skills/demo/notes.tmp").write_text("ignored\n")
    (repo / ".agents/skills/other/SKILL.md").unlink()

    found = guidance.read_guidance(None)

    assert found["AGENTS.md"].content == b"working guidance\n"
    assert found[".agents/skills/demo/new.md"].content == b"untracked\n"
    assert found[".agents/skills/demo/run.sh"].mode == "100755"
    assert found[".claude/skills/demo"] == guidance.GuidanceFile("120000", b"../../.agents/skills/demo")
    assert ".agents/skills/demo/notes.tmp" not in found
    assert ".agents/skills/other/SKILL.md" not in found


def test_find_ignored_skill_entries_names_what_the_working_version_leaves_out(source_repo):
    repo = source_repo.path
    (repo / ".gitignore").write_text("*.tmp\n/.claude/skills/new\n")
    (repo / ".claude/skills/new").symlink_to("../../.agents/skills/new")

    assert guidance.find_ignored_skill_entries() == [".claude/skills/new"]


def make_versions_suite(source_repo, name):
    directory = source_repo.suites / name
    return suites.load_suite(directory, source_repo.suites, source_repo.sha)


@pytest.mark.parametrize(
    ("suite", "edit", "labels"),
    [
        pytest.param("agents-md", None, ["main"], id="unchanged"),
        pytest.param("agents-md", ("AGENTS.md", "changed\n"), ["main", "working"], id="tested-file"),
        pytest.param("agents-md", ("providers/AGENTS.md", "changed\n"), ["main"], id="other-agents-md"),
        pytest.param("demo", (".agents/skills/demo/new.md", "added\n"), ["main", "working"], id="skill-file"),
        pytest.param("demo", ("AGENTS.md", "changed\n"), ["main"], id="agents-md-for-skill"),
    ],
)
def test_list_versions_adds_working_only_when_the_tested_files_change(source_repo, suite, edit, labels):
    if edit:
        (source_repo.path / edit[0]).write_text(edit[1])

    versions = guidance.list_versions(make_versions_suite(source_repo, suite), source_repo.sha, full=False)

    assert [version.label for version in versions] == labels


def test_list_versions_working_carries_every_guidance_change(source_repo):
    (source_repo.path / "AGENTS.md").write_text("changed\n")
    (source_repo.path / "providers/AGENTS.md").write_text("changed too\n")

    main, working = guidance.list_versions(
        make_versions_suite(source_repo, "agents-md"), source_repo.sha, full=False
    )

    assert main.guidance["providers/AGENTS.md"].content == b"provider guidance\n"
    assert working.guidance["providers/AGENTS.md"].content == b"changed too\n"


@pytest.mark.parametrize(
    ("suite", "removed"),
    [
        pytest.param("agents-md", {"AGENTS.md"}, id="agents-md"),
        pytest.param(
            "demo",
            {
                ".agents/skills/demo/SKILL.md",
                ".agents/skills/demo/run.sh",
                ".claude/skills/demo",
                ".github/skills/demo",
            },
            id="whole-skill-and-links",
        ),
    ],
)
def test_list_versions_baseline_drops_what_the_suite_tests(source_repo, suite, removed):
    main, baseline = guidance.list_versions(
        make_versions_suite(source_repo, suite), source_repo.sha, full=True
    )

    assert baseline.label == "baseline"
    assert set(main.guidance) - set(baseline.guidance) == removed


def test_list_versions_baseline_of_part_of_a_skill_drops_the_whole_skill(source_repo):
    root = source_repo.path
    (root / ".agents/skills/demo/locales").mkdir()
    for locale in ("xx", "yy"):
        (root / f".agents/skills/demo/locales/{locale}.md").write_text(f"{locale} rules\n")
    suite_dir = source_repo.suites / "demo/locales/xx"
    suite_dir.mkdir(parents=True)
    (suite_dir / "cases.yaml").write_text(source_repo.case)
    for args in (
        ["add", "-A"],
        ["-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-qm", "xx"],
    ):
        subprocess.run(["git", "-C", str(root), *args], check=True)
    sha = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()

    main, baseline = guidance.list_versions(
        suites.load_suite(suite_dir, source_repo.suites, sha), sha, full=True
    )

    assert set(main.guidance) - set(baseline.guidance) == {
        ".agents/skills/demo/SKILL.md",
        ".agents/skills/demo/run.sh",
        ".agents/skills/demo/locales/xx.md",
        ".agents/skills/demo/locales/yy.md",
        ".claude/skills/demo",
        ".github/skills/demo",
    }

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
from unittest import mock

import pytest
from ci.prek.check_eval_hash import (
    HASH_FILE_NAME,
    compute_suite_hash,
    find_subject_paths,
    find_suite_dirs,
    list_files,
    list_suite_files,
    main,
    read_recorded_hash,
    read_suite_content,
    write_recorded_hash,
)

SKILL = ".agents/skills/demo"


@pytest.fixture
def repo(tmp_path):
    """A git repo with AGENTS.md, dev/AGENTS.md, a skill ``demo`` with two locale guides, and a suite for each.

    Suites: ``agents-md``, ``dev/agents-md``, and ``demo/locales/xx`` and
    ``demo/locales/yy`` in the group ``demo``, whose ``schema.json`` both share.
    """
    root = tmp_path / "repo"
    (root / SKILL / "locales").mkdir(parents=True)
    (root / "AGENTS.md").write_text("golden rule\n")
    (root / "dev").mkdir()
    (root / "dev" / "AGENTS.md").write_text("dev rules\n")
    (root / SKILL / "SKILL.md").write_text("skill body\n")
    for locale in ("xx", "yy"):
        (root / SKILL / "locales" / f"{locale}.md").write_text(f"{locale} rules\n")
    suites = root / "suites"
    for name in ("agents-md", "dev/agents-md", "demo/locales/xx", "demo/locales/yy"):
        suite = suites / name
        suite.mkdir(parents=True)
        (suite / "cases.yaml").write_text("- description: case\n")
    (suites / "demo" / "schema.json").write_text('{"type": "object", "required": []}\n')
    subprocess.run(["git", "init", "--quiet", str(root)], check=True)
    subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
    return SimpleNamespace(
        root=root,
        suites=suites,
        agents_md=suites / "agents-md",
        dev=suites / "dev/agents-md",
        xx=suites / "demo/locales/xx",
    )


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        pytest.param("agents-md", ["AGENTS.md"], id="agents-md"),
        pytest.param("dev/agents-md", ["dev/AGENTS.md"], id="nested-agents-md"),
        pytest.param("demo", [SKILL], id="whole-skill"),
        pytest.param("demo/locales/xx", [f"{SKILL}/SKILL.md", f"{SKILL}/locales/xx.md"], id="skill-file"),
        pytest.param("demo/locales", [f"{SKILL}/SKILL.md", f"{SKILL}/locales"], id="skill-folder"),
    ],
)
def test_find_subject_paths_follows_the_suite_name(repo, name, expected):
    assert find_subject_paths(name, repo.root) == expected


@pytest.mark.parametrize(
    ("name", "match"),
    [
        pytest.param("no-such-skill", "names no skill", id="unknown-skill"),
        pytest.param(
            "docs/agents-md", "names no AGENTS.md: docs/AGENTS.md does not exist", id="unknown-agents-md"
        ),
        pytest.param(
            "demo/locales/zz", "no file or folder .agents/skills/demo/locales/zz", id="unknown-file"
        ),
    ],
)
def test_find_subject_paths_rejects_a_name_that_points_at_nothing(repo, name, match):
    with pytest.raises(ValueError, match=match):
        find_subject_paths(name, repo.root)


def test_list_files_includes_untracked_and_skips_ignored_and_symlinks(repo):
    skill = repo.root / SKILL
    (skill / "locales" / "zz.md").write_text("new locale\n")
    (repo.root / ".gitignore").write_text("*.tmp\n")
    (skill / "notes.tmp").write_text("ignored\n")
    (skill / "link.md").symlink_to("SKILL.md")

    files = list_files(repo.root, [SKILL])

    assert f"{SKILL}/locales/zz.md" in files
    assert f"{SKILL}/notes.tmp" not in files
    assert f"{SKILL}/link.md" not in files


def test_list_suite_files_has_own_and_group_files_but_no_sibling_suite(repo):
    write_recorded_hash("abc", repo.xx / HASH_FILE_NAME)

    assert list_suite_files(repo.xx, repo.suites, repo.root) == [
        "suites/demo/locales/xx/cases.yaml",
        "suites/demo/schema.json",
    ]


def test_find_suite_dirs_rejects_a_suite_inside_another(repo):
    (repo.xx / "inner").mkdir()
    (repo.xx / "inner" / "cases.yaml").write_text("- description: inner\n")

    with pytest.raises(ValueError, match="nested inside other suites: demo/locales/xx/inner"):
        find_suite_dirs(repo.suites)


def test_compute_suite_hash_is_deterministic(repo):
    assert compute_suite_hash(repo.xx, repo.suites, repo.root) == compute_suite_hash(
        repo.xx, repo.suites, repo.root
    )


@pytest.mark.parametrize(
    ("suite", "edit"),
    [
        pytest.param("agents_md", lambda root: (root / "AGENTS.md").write_text("revised\n"), id="agents-md"),
        pytest.param(
            "dev", lambda root: (root / "dev/AGENTS.md").write_text("revised\n"), id="nested-agents-md"
        ),
        pytest.param(
            "agents_md",
            lambda root: (root / "AGENTS.md").write_text("golden rule\n<!-- a comment the agent reads -->\n"),
            id="agents-md-comment",
        ),
        pytest.param(
            "xx", lambda root: (root / SKILL / "SKILL.md").write_text("revised\n"), id="skill-entry"
        ),
        pytest.param(
            "xx", lambda root: (root / SKILL / "locales/xx.md").write_text("revised\n"), id="own-locale-guide"
        ),
        pytest.param(
            "xx",
            lambda root: (root / "suites/demo/locales/xx/cases.yaml").write_text("- description: revised\n"),
            id="case-content",
        ),
        pytest.param(
            "xx",
            lambda root: (root / "suites/demo/locales/xx/extra.json").write_text("{}\n"),
            id="suite-file-added",
        ),
        pytest.param(
            "xx",
            lambda root: (root / "suites/demo/locales/xx/cases.yaml").rename(
                root / "suites/demo/locales/xx/renamed.yaml"
            ),
            id="suite-file-renamed",
        ),
        pytest.param(
            "xx",
            lambda root: (root / "suites/demo/schema.json").write_text(
                '{"type": "object", "required": ["a"]}'
            ),
            id="group-file-value",
        ),
    ],
)
def test_compute_suite_hash_changes_with_what_the_suite_tests_or_its_cases(repo, suite, edit):
    suite_dir = getattr(repo, suite)
    before = compute_suite_hash(suite_dir, repo.suites, repo.root)

    edit(repo.root)

    assert compute_suite_hash(suite_dir, repo.suites, repo.root) != before


@pytest.mark.parametrize(
    ("suite", "edit"),
    [
        pytest.param(
            "xx", lambda root: (root / "AGENTS.md").write_text("revised\n"), id="agents-md-for-skill"
        ),
        pytest.param(
            "xx",
            lambda root: (root / SKILL / "locales/yy.md").write_text("revised\n"),
            id="other-locale-guide",
        ),
        pytest.param(
            "agents_md",
            lambda root: (root / SKILL / "SKILL.md").write_text("revised\n"),
            id="skill-for-agents-md",
        ),
        pytest.param(
            "agents_md", lambda root: (root / "dev/AGENTS.md").write_text("revised\n"), id="nested-for-root"
        ),
        pytest.param("dev", lambda root: (root / "AGENTS.md").write_text("revised\n"), id="root-for-nested"),
        pytest.param("xx", lambda root: (root / "README.md").write_text("not tested\n"), id="other-file"),
        pytest.param(
            "xx",
            lambda root: write_recorded_hash("abc", root / "suites/demo/locales/xx" / HASH_FILE_NAME),
            id="hash-file",
        ),
        pytest.param(
            "xx",
            lambda root: (root / "suites/demo/locales/yy/cases.yaml").write_text("- description: x\n"),
            id="sibling-suite",
        ),
        pytest.param(
            "xx",
            lambda root: [
                (root / ".gitignore").write_text(".DS_Store\n"),
                (root / "suites/demo/locales/xx/.DS_Store").write_text("finder state\n"),
            ],
            id="ignored-file",
        ),
        pytest.param(
            "xx",
            lambda root: (root / "suites/demo/locales/xx/cases.yaml").write_text(
                "# Why this case exists.\n- description: case  # inline note\n"
            ),
            id="yaml-comment",
        ),
        pytest.param(
            "xx",
            lambda root: (root / "suites/demo/locales/xx/cases.yaml").write_text("[{description: case}]\n"),
            id="yaml-formatting",
        ),
        pytest.param(
            "xx",
            lambda root: (root / "suites/demo/schema.json").write_text(
                '{\n  "required": [],\n  "type": "object"\n}\n'
            ),
            id="json-formatting-and-key-order",
        ),
    ],
)
def test_compute_suite_hash_ignores_what_the_suite_does_not_use(repo, suite, edit):
    suite_dir = getattr(repo, suite)
    before = compute_suite_hash(suite_dir, repo.suites, repo.root)

    edit(repo.root)

    assert compute_suite_hash(suite_dir, repo.suites, repo.root) == before


def test_read_recorded_hash_returns_none_when_missing(tmp_path):
    assert read_recorded_hash(tmp_path / "absent.txt") is None


def test_write_then_read_roundtrip(tmp_path):
    hash_file = tmp_path / HASH_FILE_NAME

    write_recorded_hash("abc123", hash_file)

    assert read_recorded_hash(hash_file) == "abc123"
    assert hash_file.read_text().startswith("# Generated by dev/skill-evals/eval.py")
    assert hash_file.read_text().endswith("abc123\n")


def record_every_suite(root, suites):
    for suite in find_suite_dirs(suites):
        write_recorded_hash(compute_suite_hash(suite, suites, root), suite / HASH_FILE_NAME)


def test_main_passes_when_every_suite_hash_matches(repo, capsys):
    record_every_suite(repo.root, repo.suites)

    with (
        mock.patch("ci.prek.check_eval_hash.REPO_ROOT", repo.root),
        mock.patch("ci.prek.check_eval_hash.SUITES_DIR", repo.suites),
    ):
        assert main() == 0

    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("record_stale_hash", [True, False], ids=["stale-hash", "missing-file"])
def test_main_fails_and_names_the_stale_suite(repo, capsys, record_stale_hash):
    record_every_suite(repo.root, repo.suites)
    if record_stale_hash:
        (repo.root / SKILL / "locales/xx.md").write_text("changed after the recorded run\n")
    else:
        (repo.xx / HASH_FILE_NAME).unlink()

    with (
        mock.patch("ci.prek.check_eval_hash.REPO_ROOT", repo.root),
        mock.patch("ci.prek.check_eval_hash.SUITES_DIR", repo.suites),
    ):
        assert main() == 1

    err = capsys.readouterr().err
    assert "changed without a rerun: demo/locales/xx\n" in err
    assert "prek run run-skill-eval --hook-stage manual --all-files" in err
    assert "SKIP=check-eval-hash" in err


def test_main_reports_a_suite_that_names_no_skill(repo, capsys):
    (repo.suites / "typo").mkdir()
    (repo.suites / "typo" / "cases.yaml").write_text("- description: case\n")

    with (
        mock.patch("ci.prek.check_eval_hash.REPO_ROOT", repo.root),
        mock.patch("ci.prek.check_eval_hash.SUITES_DIR", repo.suites),
    ):
        assert main() == 1

    assert "suite 'typo' names no skill" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("name", "content"),
    [
        pytest.param("cases.yaml", "- description: [unclosed\n", id="yaml"),
        pytest.param("schema.json", "{not json", id="json"),
    ],
)
def test_read_suite_content_rejects_files_it_cannot_read_as_data(tmp_path, name, content):
    (tmp_path / name).write_text(content)

    with pytest.raises(ValueError, match="cannot be read as data"):
        read_suite_content(tmp_path / name)

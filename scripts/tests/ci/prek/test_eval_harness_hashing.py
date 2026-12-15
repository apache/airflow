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

import pytest
from eval_harness.exceptions import EvalSetupError
from eval_harness.hashing import (
    HASH_FILE_NAME,
    build_eval_command,
    compute_suite_hash,
    list_suite_files,
    read_recorded_hash,
    read_suite_content,
    write_recorded_hash,
)

SKILL = ".agents/skills/demo"


def test_list_suite_files_has_own_and_group_files_but_no_sibling_suite(suites_repo):
    write_recorded_hash("abc", suites_repo.xx / HASH_FILE_NAME)

    assert list_suite_files(suites_repo.xx, suites_repo.suites, suites_repo.root) == [
        "suites/demo/locales/xx/cases.yaml",
        "suites/demo/schema.json",
    ]


def test_compute_suite_hash_is_deterministic(suites_repo):
    assert compute_suite_hash(suites_repo.xx, suites_repo.suites, suites_repo.root, 1) == compute_suite_hash(
        suites_repo.xx, suites_repo.suites, suites_repo.root, 1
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
        pytest.param("xx", lambda root: (root / ".claude/skills/demo").unlink(), id="skill-link-removed"),
        pytest.param(
            "xx",
            lambda root: [
                (root / ".claude/skills/demo").unlink(),
                (root / ".claude/skills/demo").symlink_to("../../.agents/skills/other"),
            ],
            id="skill-link-retargeted",
        ),
    ],
)
def test_compute_suite_hash_changes_with_what_the_suite_tests_or_its_cases(suites_repo, suite, edit):
    suite_dir = getattr(suites_repo, suite)
    before = compute_suite_hash(suite_dir, suites_repo.suites, suites_repo.root, 1)

    edit(suites_repo.root)

    assert compute_suite_hash(suite_dir, suites_repo.suites, suites_repo.root, 1) != before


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
def test_compute_suite_hash_ignores_what_the_suite_does_not_use(suites_repo, suite, edit):
    suite_dir = getattr(suites_repo, suite)
    before = compute_suite_hash(suite_dir, suites_repo.suites, suites_repo.root, 1)

    edit(suites_repo.root)

    assert compute_suite_hash(suite_dir, suites_repo.suites, suites_repo.root, 1) == before


def test_compute_suite_hash_changes_with_the_run_version(suites_repo):
    assert compute_suite_hash(suites_repo.xx, suites_repo.suites, suites_repo.root, 2) != compute_suite_hash(
        suites_repo.xx, suites_repo.suites, suites_repo.root, 1
    )


def test_read_recorded_hash_returns_none_when_missing(tmp_path):
    assert read_recorded_hash(tmp_path / "absent.txt") is None


def test_write_then_read_roundtrip(tmp_path):
    hash_file = tmp_path / HASH_FILE_NAME

    write_recorded_hash("abc123", hash_file)

    assert read_recorded_hash(hash_file) == "abc123"
    assert hash_file.read_text().startswith("# Generated by dev/skill-evals/eval.py")
    assert f"Run `{build_eval_command()}` to regenerate." in hash_file.read_text()
    assert hash_file.read_text().endswith("abc123\n")


@pytest.mark.parametrize(
    ("name", "content"),
    [
        pytest.param("cases.yaml", "- description: [unclosed\n", id="yaml"),
        pytest.param("schema.json", "{not json", id="json"),
    ],
)
def test_read_suite_content_rejects_files_it_cannot_read_as_data(tmp_path, name, content):
    (tmp_path / name).write_text(content)

    with pytest.raises(EvalSetupError, match="cannot be read as data"):
        read_suite_content(tmp_path / name)

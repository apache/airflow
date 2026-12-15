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
from eval_harness.subjects import find_subject_paths, find_suite_dirs, list_files

SKILL = ".agents/skills/demo"
LINKS = [".claude/skills/demo", ".github/skills/demo"]


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        pytest.param("agents-md", ["AGENTS.md"], id="agents-md"),
        pytest.param("dev/agents-md", ["dev/AGENTS.md"], id="nested-agents-md"),
        pytest.param("demo", [SKILL, *LINKS], id="whole-skill"),
        pytest.param(
            "demo/locales/xx", [f"{SKILL}/SKILL.md", f"{SKILL}/locales/xx.md", *LINKS], id="skill-file"
        ),
        pytest.param("demo/locales", [f"{SKILL}/SKILL.md", f"{SKILL}/locales", *LINKS], id="skill-folder"),
    ],
)
def test_find_subject_paths_follows_the_suite_name(suites_repo, name, expected):
    assert find_subject_paths(name, suites_repo.root) == expected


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
def test_find_subject_paths_rejects_a_name_that_points_at_nothing(suites_repo, name, match):
    with pytest.raises(EvalSetupError, match=match):
        find_subject_paths(name, suites_repo.root)


def test_list_files_includes_untracked_and_skips_ignored_and_symlinks(suites_repo):
    skill = suites_repo.root / SKILL
    (skill / "locales" / "zz.md").write_text("new locale\n")
    (suites_repo.root / ".gitignore").write_text("*.tmp\n")
    (skill / "notes.tmp").write_text("ignored\n")
    (skill / "link.md").symlink_to("SKILL.md")

    files = list_files(suites_repo.root, [SKILL])

    assert f"{SKILL}/locales/zz.md" in files
    assert f"{SKILL}/notes.tmp" not in files
    assert f"{SKILL}/link.md" not in files
    assert f"{SKILL}/link.md" in list_files(suites_repo.root, [SKILL], include_symlinks=True)


def test_find_suite_dirs_rejects_a_suite_inside_another(suites_repo):
    (suites_repo.xx / "inner").mkdir()
    (suites_repo.xx / "inner" / "cases.yaml").write_text("- description: inner\n")

    with pytest.raises(EvalSetupError, match="nested inside other suites: demo/locales/xx/inner"):
        find_suite_dirs(suites_repo.suites)

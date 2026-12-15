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

from unittest import mock

import pytest
from check_eval_hash import main
from eval_harness.hashing import compute_guidance_hash, compute_skill_hash, write_recorded_hash


@pytest.fixture
def hook_paths(guidance, skill, tmp_path):
    """Point the hook at the tmp inputs, with the AGENTS.md hash recorded as current."""
    agents_file, cases_dir = guidance
    skill_file, suite_dir = skill
    hash_file = tmp_path / "last-eval-hash.txt"
    write_recorded_hash(compute_guidance_hash(agents_file, cases_dir), hash_file)
    with (
        mock.patch("check_eval_hash.AGENTS_FILE", agents_file),
        mock.patch("check_eval_hash.CASES_DIR", cases_dir),
        mock.patch("check_eval_hash.HASH_FILE", hash_file),
        mock.patch("check_eval_hash.SKILLS_DIR", skill_file.parent.parent),
        mock.patch("check_eval_hash.SKILL_EVALS_DIR", suite_dir.parent),
    ):
        yield hash_file


def test_main_passes_when_hash_matches(guidance, tmp_path, capsys):
    agents_file, cases_dir = guidance
    hash_file = tmp_path / "last-eval-hash.txt"
    write_recorded_hash(compute_guidance_hash(agents_file, cases_dir), hash_file)

    with (
        mock.patch("check_eval_hash.AGENTS_FILE", agents_file),
        mock.patch("check_eval_hash.CASES_DIR", cases_dir),
        mock.patch("check_eval_hash.HASH_FILE", hash_file),
        mock.patch("check_eval_hash.SKILL_EVALS_DIR", tmp_path / "no-skill-suites"),
    ):
        assert main() == 0

    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("record_stale_hash", [True, False], ids=["stale-hash", "missing-file"])
def test_main_fails_on_mismatch_or_missing_record(guidance, tmp_path, capsys, record_stale_hash):
    agents_file, cases_dir = guidance
    hash_file = tmp_path / "last-eval-hash.txt"
    if record_stale_hash:
        write_recorded_hash(compute_guidance_hash(agents_file, cases_dir), hash_file)
        agents_file.write_text("changed after the recorded run\n")

    with (
        mock.patch("check_eval_hash.AGENTS_FILE", agents_file),
        mock.patch("check_eval_hash.CASES_DIR", cases_dir),
        mock.patch("check_eval_hash.HASH_FILE", hash_file),
        mock.patch("check_eval_hash.SKILL_EVALS_DIR", tmp_path / "no-skill-suites"),
    ):
        assert main() == 1

    err = capsys.readouterr().err
    assert "prek run run-skill-eval" in err
    assert "SKIP=check-eval-hash" in err


def test_main_passes_when_a_skill_suite_hash_matches(skill, hook_paths, capsys):
    skill_file, suite_dir = skill
    write_recorded_hash(compute_skill_hash(skill_file, suite_dir), suite_dir / "last-eval-hash.txt")

    assert main() == 0
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("record_stale_hash", [True, False], ids=["stale-hash", "missing-file"])
def test_main_fails_when_a_skill_changed_without_its_eval(skill, hook_paths, capsys, record_stale_hash):
    skill_file, suite_dir = skill
    if record_stale_hash:
        write_recorded_hash(compute_skill_hash(skill_file, suite_dir), suite_dir / "last-eval-hash.txt")
        skill_file.write_text("draft rules, changed after the recorded run\n")

    assert main() == 1

    err = capsys.readouterr().err
    assert f"SKILL_NAME={suite_dir.name} prek run run-skill-eval" in err
    assert "AGENTS.md or dev/skill-evals/cases/" not in err


def test_main_ignores_skills_without_a_suite(skill, hook_paths, capsys):
    skill_file, suite_dir = skill
    write_recorded_hash(compute_skill_hash(skill_file, suite_dir), suite_dir / "last-eval-hash.txt")
    other = skill_file.parent.parent / "no-cases-yet" / "SKILL.md"
    other.parent.mkdir()
    other.write_text("a skill nobody has written cases for\n")

    assert main() == 0


def test_main_fails_on_a_suite_for_a_skill_that_does_not_exist(skill, hook_paths, capsys):
    skill_file, suite_dir = skill
    write_recorded_hash(compute_skill_hash(skill_file, suite_dir), suite_dir / "last-eval-hash.txt")
    orphan = suite_dir.parent / "renamed-skill" / "cases"
    orphan.mkdir(parents=True)
    (orphan / "titles.yaml").write_text("- description: case\n")

    assert main() == 1
    assert ".agents/skills/renamed-skill/SKILL.md" in capsys.readouterr().err

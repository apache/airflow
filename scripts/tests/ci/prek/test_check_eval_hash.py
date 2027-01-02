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
from check_eval_hash import main
from eval_harness import hashing, repo, subjects
from eval_harness.hashing import HASH_FILE_NAME, build_eval_command, compute_suite_hash, write_recorded_hash
from eval_harness.subjects import find_suite_dirs

SKILL = ".agents/skills/demo"


@pytest.fixture(autouse=True)
def hook_reads_suites_repo(monkeypatch, suites_repo):
    """Point the hook's repository and suites folder at ``suites_repo``."""
    monkeypatch.setattr(repo, "REPO_ROOT", suites_repo.root)
    monkeypatch.setattr(subjects, "SUITES_DIR", suites_repo.suites)


def record_every_suite(root, suites):
    for suite in find_suite_dirs(suites):
        write_recorded_hash(
            compute_suite_hash(suite, suites, root, hashing.RUN_VERSION), suite / HASH_FILE_NAME
        )


def test_main_passes_when_every_suite_hash_matches(suites_repo, capsys):
    record_every_suite(suites_repo.root, suites_repo.suites)

    assert main() == 0

    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("record_stale_hash", [True, False], ids=["stale-hash", "missing-file"])
def test_main_fails_and_names_the_stale_suite(suites_repo, capsys, record_stale_hash):
    record_every_suite(suites_repo.root, suites_repo.suites)
    if record_stale_hash:
        (suites_repo.root / SKILL / "locales/xx.md").write_text("changed after the recorded run\n")
    else:
        (suites_repo.xx / HASH_FILE_NAME).unlink()

    assert main() == 1

    err = capsys.readouterr().err
    assert "changed without a rerun: demo/locales/xx\n" in err
    assert f"Run:  {build_eval_command()}\n" in err
    assert build_eval_command() == "prek run run-skill-eval --hook-stage manual --all-files"
    assert "SKIP=check-eval-hash" in err


def test_main_reports_a_suite_that_names_no_skill(suites_repo, capsys):
    (suites_repo.suites / "typo").mkdir()
    (suites_repo.suites / "typo" / "cases.yaml").write_text("- description: case\n")

    assert main() == 1

    assert "suite 'typo' names no skill" in capsys.readouterr().err


def test_main_makes_every_suite_due_when_the_run_version_is_raised(monkeypatch, suites_repo, capsys):
    record_every_suite(suites_repo.root, suites_repo.suites)
    monkeypatch.setattr(hashing, "RUN_VERSION", hashing.RUN_VERSION + 1)

    assert main() == 1

    assert "changed without a rerun: agents-md, demo/locales/xx, demo/locales/yy, dev/agents-md\n" in (
        capsys.readouterr().err
    )


@pytest.mark.parametrize(
    "old_file", ["skills/demo/cases/case.yaml", "cases/newsfragment.yaml", "last-eval-hash.txt"]
)
def test_main_fails_on_a_file_in_the_old_suite_layout(suites_repo, capsys, old_file):
    record_every_suite(suites_repo.root, suites_repo.suites)
    path = suites_repo.root / old_file
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("- description: case\n")

    assert main() == 1

    err = capsys.readouterr().err
    assert f"old suite layout:\n  {old_file}\n" in err
    assert "dev/skill-evals/suites/<name>/" in err

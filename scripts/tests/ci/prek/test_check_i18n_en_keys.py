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

import json
import subprocess
from pathlib import Path

import pytest
from ci.prek import check_i18n_en_keys as hook, common_prek_utils


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param("Active", "Not paused", id="other-words"),
        pytest.param("Navigation: {{arrow}}", "Navigation: Shift+{{arrow}}", id="added-detail"),
        pytest.param("{{count}} runs", "{{total}} runs", id="other-variable"),
        pytest.param("{{dagId}} runs", "{{dagid}} runs", id="letter-case-of-a-variable"),
        pytest.param("Delete $t(dagRun_one)", "Delete $t(dagrun_one)", id="letter-case-of-a-reference"),
        pytest.param("At {{date}}", "At {{date, datetime}}", id="other-format"),
    ],
)
def test_changed_content_is_reported(old, new):
    changed = hook.find_changed_texts({"dags": {"a.b": old}}, {"dags": {"a.b": new}})
    assert changed == [("dags:a.b", old, new)]


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param("Trigger DAG", "Trigger Dag", id="letter-case"),
        pytest.param("Clear  all ", "Clear all", id="spacing"),
        pytest.param("{{count}} runs", "{{ count, number }} runs", id="number-format"),
    ],
)
def test_formatting_change_passes(old, new):
    assert not hook.find_changed_texts({"dags": {"a": old}}, {"dags": {"a": new}})


class Repo:
    def __init__(self, path: Path):
        self.path = path

    def git(self, *args: str) -> str:
        command = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args]
        return subprocess.run(command, cwd=self.path, check=True, capture_output=True, text=True).stdout

    def write(self, **texts: str) -> None:
        file = self.path / hook.EN_LOCALE / "dag.json"
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(json.dumps({"nested": texts}))
        self.git("add", ".")

    def commit(self, **texts: str) -> None:
        self.write(**texts)
        self.git("commit", "-q", "--no-verify", "-m", "change")


@pytest.fixture
def repo(tmp_path, monkeypatch):
    repo = Repo(tmp_path / "repo")
    repo.path.mkdir()
    repo.git("init", "-q", "-b", "main")
    repo.commit(a="Old text")
    repo.git("update-ref", "refs/remotes/origin/main", "main")
    repo.git("switch", "-q", "-c", "feature")
    monkeypatch.chdir(repo.path)
    monkeypatch.setattr(hook, "AIRFLOW_ROOT_PATH", repo.path)
    monkeypatch.setattr(hook, "read_airflow_branch", lambda: "main")
    for name in ("CI", *common_prek_utils.GIT_REPO_OVERRIDE_VARIABLES):
        monkeypatch.delenv(name, raising=False)
    return repo


def assert_change_is_reported(capsys) -> None:
    assert hook.main() == 1
    assert "dag:nested.a" in capsys.readouterr().out


def test_local_commit_that_changes_a_text_fails(repo, capsys):
    repo.write(a="New text")
    assert_change_is_reported(capsys)


def test_renamed_key_passes(repo):
    repo.write(b="New text")
    assert hook.main() == 0


def test_remote_that_was_not_fetched_lately_is_ignored(repo, capsys):
    repo.git("update-ref", "refs/remotes/a-stale/main", "main")
    repo.commit(a="Text already changed on main")
    repo.git("update-ref", "refs/remotes/origin/main", "HEAD")
    assert hook.main() == 0
    repo.write(a="New text")
    assert_change_is_reported(capsys)


def test_key_added_on_the_branch_can_be_reworded(repo):
    repo.commit(a="Old text", b="First wording")
    repo.write(a="Old text", b="Second wording")
    assert hook.main() == 0


def _merge_into_main(repo: Repo) -> None:
    repo.git("switch", "-q", "--detach", "main")
    repo.git("merge", "-q", "--no-ff", "--no-verify", "-m", "merge", "feature")


def test_ci_compares_a_pull_request_with_its_base(repo, monkeypatch, capsys):
    monkeypatch.setenv("CI", "true")
    repo.commit(a="New text")
    _merge_into_main(repo)
    assert_change_is_reported(capsys)


def test_ci_does_not_report_a_change_made_on_the_base(repo, monkeypatch):
    monkeypatch.setenv("CI", "true")
    repo.git("commit", "-q", "--allow-empty", "--no-verify", "-m", "unrelated")
    repo.git("switch", "-q", "main")
    repo.commit(a="New text")
    _merge_into_main(repo)
    assert hook.main() == 0


def test_ci_does_not_check_a_pushed_commit(repo, monkeypatch):
    monkeypatch.setenv("CI", "true")
    repo.commit(a="New text")
    assert hook.main() == 0


def test_ci_fetches_the_base_of_a_shallow_checkout(repo, monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("CI", "true")
    repo.commit(a="New text")
    _merge_into_main(repo)
    repo.git("branch", "merged")
    repo.git("config", "uploadpack.allowAnySHA1InWant", "true")
    clone = tmp_path / "clone"
    repo.git("clone", "-q", "--depth=1", "--branch=merged", repo.path.as_uri(), str(clone))
    monkeypatch.chdir(clone)
    monkeypatch.setattr(hook, "AIRFLOW_ROOT_PATH", clone)
    assert_change_is_reported(capsys)


def test_base_that_cannot_be_read_fails(repo, monkeypatch, capsys):
    monkeypatch.setattr(hook, "find_local_base", lambda: "missing")
    assert hook.main() == 1
    assert "Could not read" in capsys.readouterr().out

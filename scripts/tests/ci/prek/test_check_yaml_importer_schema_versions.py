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

import os
import re
import subprocess
from pathlib import Path

import pytest
from ci.prek import check_yaml_importer_schema_versions as hook

MODELS_FILE = hook.MODELS_DIR.joinpath("__init__.py")

RELEASED = "2026-10-30"
UNRELEASED = "2027-02-28"
RELEASE_NOTES = """\
Airflow 3.5.0 (unreleased)
--------------------------

Airflow 3.4.0 (2026-11-06)
--------------------------

Airflow 3.4.0 introduces things (#1)

Airflow 3.3.2 (2026-09-17)
--------------------------
"""


def _versions_init(*dates: str) -> str:
    versions = "".join(f'        Version("{date}"),\n' for date in dates)
    return f"bundle = VersionBundle(\n        HeadVersion(),\n{versions})\n"


class TestHeadVersion:
    def test_newest_date_is_returned(self):
        assert hook.head_version(_versions_init(RELEASED, UNRELEASED, "2026-12-01")) == UNRELEASED

    def test_version_with_changes_is_matched(self):
        assert (
            hook.head_version('Version(\n    "2027-02-28",\n    FlattenKeyedXComReference,\n)') == UNRELEASED
        )

    def test_no_version_returns_none(self):
        assert hook.head_version("bundle = VersionBundle(HeadVersion())") is None


class TestLatestRelease:
    def test_unreleased_header_and_prose_are_skipped(self):
        assert hook.latest_release(RELEASE_NOTES) == hook.Release("3.4.0", "2026-11-06")

    @pytest.mark.parametrize(
        "notes",
        [
            "",
            "Airflow 3.5.0 (unreleased)\n--------------------------\n",
            "Airflow 3.4.0 (November 6, 2026)\n",
        ],
        ids=["empty", "only-unreleased", "undated"],
    )
    def test_no_dated_header_returns_none(self, notes):
        assert hook.latest_release(notes) is None


def _git(repo: Path, *args: str | Path) -> str:
    return subprocess.run(["git", *args], cwd=repo, capture_output=True, text=True, check=True).stdout


class Repo:
    """A work tree whose ``origin`` (a local bare repository) has the target branch ``main``."""

    def __init__(self, root: Path):
        self.path = root.joinpath("work")
        origin = root.joinpath("origin.git")
        subprocess.run(["git", "init", "-q", "--bare", "-b", "main", origin], check=True)
        subprocess.run(["git", "init", "-q", "-b", "main", self.path], check=True)
        _git(self.path, "remote", "add", "origin", origin)

    def write(self, path: Path, content: str) -> None:
        target = self.path.joinpath(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)

    def commit(self, message: str) -> str:
        _git(self.path, "add", "-A")
        _git(self.path, "commit", "-q", "-m", message)
        return _git(self.path, "rev-parse", "HEAD").strip()

    def push_main(self) -> None:
        _git(self.path, "push", "-q", "origin", "HEAD:main")


@pytest.fixture
def repo(tmp_path, monkeypatch):
    for name in ("GITHUB_BASE_REF", "DEFAULT_BRANCH", "PRE_COMMIT_FROM_REF"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.fspath(tmp_path.joinpath("gitconfig")))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for name in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{name}_NAME", "Test")
        monkeypatch.setenv(f"GIT_{name}_EMAIL", "test@example.com")

    repo = Repo(tmp_path)
    repo.write(hook.RELEASE_NOTES_PATH, RELEASE_NOTES)
    repo.write(hook.VERSIONS_INIT_PATH, _versions_init(RELEASED))
    repo.write(MODELS_FILE, "# models\n")
    repo.write(hook.SNAPSHOT_PATH, '{"v": 1}\n')
    repo.commit("Initial")
    repo.push_main()
    monkeypatch.chdir(repo.path)
    return repo


def _output(capsys) -> str:
    """The captured stdout, without the ANSI styling the shared console forces."""
    return re.sub(r"\x1b\[[0-9;]*m", "", capsys.readouterr().out)


def _run(monkeypatch, *files: Path) -> int:
    monkeypatch.setattr("sys.argv", ["hook", *map(os.fspath, files)])
    return hook.main()


def _change_schema(repo: Repo) -> None:
    repo.write(MODELS_FILE, "# models, changed\n")
    repo.write(hook.SNAPSHOT_PATH, '{"v": 2}\n')


SCHEMA_FILES = (MODELS_FILE, hook.SNAPSHOT_PATH)


class TestReleasedHeadVersion:
    def test_snapshot_change_fails(self, repo, monkeypatch, capsys):
        _change_schema(repo)
        assert _run(monkeypatch, *SCHEMA_FILES) == 1
        assert f"Head version {RELEASED} is released" in _output(capsys)

    def test_head_dated_on_release_day_is_released(self, repo, monkeypatch):
        repo.write(hook.VERSIONS_INIT_PATH, _versions_init(RELEASED, "2026-11-06"))
        repo.commit("Add a version")
        repo.push_main()
        _change_schema(repo)
        assert _run(monkeypatch, *SCHEMA_FILES) == 1

    def test_any_module_of_the_models_counts(self, repo, monkeypatch):
        protocols = hook.MODELS_DIR.joinpath("_protocols.py")
        repo.write(protocols, "# protocols\n")
        repo.write(hook.SNAPSHOT_PATH, '{"v": 2}\n')
        assert _run(monkeypatch, protocols, hook.SNAPSHOT_PATH) == 1

    def test_release_notes_are_read_from_target(self, repo, monkeypatch):
        repo.write(hook.RELEASE_NOTES_PATH, "Airflow 3.3.2 (2026-09-17)\n")
        _change_schema(repo)
        assert _run(monkeypatch, *SCHEMA_FILES) == 1


class TestUnreleasedHeadVersion:
    @pytest.fixture(autouse=True)
    def _unreleased_head(self, repo):
        repo.write(hook.VERSIONS_INIT_PATH, _versions_init(RELEASED, UNRELEASED))
        repo.commit("Add a version")
        repo.push_main()

    def test_snapshot_change_passes(self, repo, monkeypatch):
        _change_schema(repo)
        assert _run(monkeypatch, *SCHEMA_FILES) == 0

    def test_without_dated_release_header_fails_closed(self, repo, monkeypatch, capsys):
        repo.write(hook.RELEASE_NOTES_PATH, "Airflow 3.5.0 (unreleased)\n")
        repo.commit("Drop release headers")
        repo.push_main()
        _change_schema(repo)
        assert _run(monkeypatch, *SCHEMA_FILES) == 1
        assert "No dated" in _output(capsys)

    def test_without_version_entries_fails_closed(self, repo, monkeypatch, capsys):
        repo.write(hook.VERSIONS_INIT_PATH, "bundle = VersionBundle(HeadVersion())\n")
        _change_schema(repo)
        assert _run(monkeypatch, *SCHEMA_FILES) == 1
        assert "No ``Version(...)`` entry" in _output(capsys)


class TestPerCommit:
    """A commit that keeps the snapshot passes, even if an earlier commit on the branch changed it."""

    @pytest.fixture
    def snapshot_commit(self, repo):
        """Commit a released-version schema change on a branch, as an earlier commit of a PR would."""
        _git(repo.path, "checkout", "-q", "-b", "feature")
        _change_schema(repo)
        return repo.commit("Change the schema")

    def test_commit_being_made_compares_with_head(self, repo, monkeypatch, snapshot_commit, capsys):
        repo.write(MODELS_FILE, "# models, changed again\n")
        _git(repo.path, "add", MODELS_FILE)
        assert _run(monkeypatch, MODELS_FILE) == 0
        assert "Snapshot unchanged since HEAD" in _output(capsys)

    def test_from_ref_after_snapshot_change_passes(self, repo, monkeypatch, snapshot_commit):
        repo.write(MODELS_FILE, "# models, changed again\n")
        repo.commit("Follow-up")
        monkeypatch.setenv("PRE_COMMIT_FROM_REF", snapshot_commit)
        assert _run(monkeypatch, MODELS_FILE) == 0

    def test_from_ref_before_snapshot_change_fails(self, repo, monkeypatch, snapshot_commit):
        monkeypatch.setenv("PRE_COMMIT_FROM_REF", f"{snapshot_commit}^")
        assert _run(monkeypatch, *SCHEMA_FILES) == 1

    def test_committed_tree_without_from_ref_is_not_compared_with_head(
        self, repo, monkeypatch, snapshot_commit
    ):
        # CI checks pushes with ``--files``: nothing is staged and the tree is HEAD itself.
        assert _run(monkeypatch, *SCHEMA_FILES) == 1

    def test_unrelated_staged_file_does_not_make_head_the_base(self, repo, monkeypatch, snapshot_commit):
        # As with ``prek run --files`` while something outside the schema is staged.
        repo.write(Path("README.md"), "readme\n")
        _git(repo.path, "add", "README.md")
        assert _run(monkeypatch, *SCHEMA_FILES) == 1

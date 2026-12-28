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
import os
import re
import shlex
import shutil
import subprocess
import sys
import types
from pathlib import Path
from textwrap import dedent
from typing import Any
from unittest import mock
from unittest.mock import patch

import pytest
import structlog
from git import Commit, Git as GitCmd, RemoteReference, Repo
from git.exc import GitCommandError, InvalidGitRepositoryError, NoSuchPathError

from airflow.dag_processing.bundles import base as bundle_base
from airflow.dag_processing.bundles.base import get_bundle_storage_root_path
from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.git.bundles.git import GitDagBundle
from airflow.providers.git.hooks.git import GitHook

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_1_PLUS, AIRFLOW_V_3_3_PLUS

DagBundleRefreshError = getattr(bundle_base, "DagBundleRefreshError", None)


def _version_str(version_result):
    """Extract version string from either a BundleVersion (3.3+) or plain str (older)."""
    if AIRFLOW_V_3_3_PLUS:
        return version_result.version
    return version_result


def _clone_from_creating_target(*_, to_path=None, **__):
    """Stand in for ``Repo.clone_from``, which creates its target directory as a real clone does."""
    if to_path is not None:
        Path(to_path).mkdir(parents=True, exist_ok=True)


@pytest.fixture(autouse=True)
def no_retry_wait():
    """The bare clone backs off between retries; do not spend that wall-clock time in tests."""
    with mock.patch.object(GitDagBundle._clone_bare_repo_if_required.retry, "sleep", autospec=True):
        yield


@pytest.fixture(autouse=True)
def bundle_temp_dir(tmp_path):
    with conf_vars({("dag_processor", "dag_bundle_storage_path"): str(tmp_path)}):
        yield tmp_path


GIT_DEFAULT_BRANCH = "main"

AIRFLOW_HTTPS_URL = "https://github.com/apache/airflow.git"
ACCESS_TOKEN = "my_access_token"
CONN_HTTPS = "my_git_conn"
CONN_ONLY_PATH = "my_git_conn_only_path"
CONN_NO_REPO_URL = "my_git_conn_no_repo_url"


@pytest.fixture
def git_repo(tmp_path_factory) -> tuple[Path, Repo]:
    directory: Path = tmp_path_factory.mktemp("repo")
    repo = Repo.init(directory)
    repo.git.symbolic_ref("HEAD", f"refs/heads/{GIT_DEFAULT_BRANCH}")
    file_path = directory / "test_dag.py"
    with open(file_path, "w") as f:
        f.write("hello world")
    repo.index.add([file_path])
    repo.index.commit("Initial commit")
    return (directory, repo)


def assert_repo_is_closed(bundle: GitDagBundle):
    # When .git was pruned, repo is cleared and there is nothing to close
    if getattr(bundle, "repo", None) is None:
        return
    # cat-file processes get left around if the repo is not closed, so check it was
    assert bundle.repo.git.cat_file_all is None
    assert bundle.bare_repo.git.cat_file_all is None
    assert bundle.repo.git.cat_file_header is None
    assert bundle.bare_repo.git.cat_file_header is None


def test_import_without_refresh_error_contract():
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            dedent(
                """
                import sys

                from airflow.dag_processing.bundles import base

                base.__dict__.pop("DagBundleRefreshError", None)
                assert "airflow.providers.git.bundles.git" not in sys.modules

                from airflow.providers.git.bundles.git import GitDagBundle

                assert issubclass(GitDagBundle, base.BaseDagBundle)
                """
            ),
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr


class TestGitDagBundle:
    @classmethod
    def teardown_class(cls) -> None:
        return

    # TODO: Potential performance issue, converted setup_class to a setup_connections function level fixture
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db, request):
        # Skip setup for tests that need to create their own connections
        if request.function.__name__ in ["test_view_url", "test_view_url_subdir"]:
            return

        create_connection_without_db(
            Connection(
                conn_id="git_default",
                host="git@github.com:apache/airflow.git",
                conn_type="git",
                extra={"strict_host_key_checking": "accept-new"},
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_HTTPS,
                host=AIRFLOW_HTTPS_URL,
                password=ACCESS_TOKEN,
                conn_type="git",
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=CONN_NO_REPO_URL,
                conn_type="git",
            )
        )

    def test_supports_versioning(self):
        assert GitDagBundle.supports_versioning is True

    def test_uses_dag_bundle_root_storage_path(self):
        bundle = GitDagBundle(name="test", tracking_ref=GIT_DEFAULT_BRANCH)
        base = get_bundle_storage_root_path()
        assert bundle.path.is_relative_to(base)

    def test_repo_url_overrides_connection_host_when_provided(self):
        bundle = GitDagBundle(name="test", tracking_ref=GIT_DEFAULT_BRANCH, repo_url="/some/other/repo")
        assert bundle.repo_url == "/some/other/repo"

    def test_https_access_token_repo_url_overrides_connection_host_when_provided(self):
        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_HTTPS,
            tracking_ref=GIT_DEFAULT_BRANCH,
            repo_url="https://github.com/apache/zzzairflow",
        )
        assert bundle.repo_url == "https://github.com/apache/zzzairflow"

    def test_falls_back_to_connection_host_when_no_repo_url_provided(self):
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        assert bundle.repo_url == bundle.hook.repo_url

    def test_subclass_log_context_uses_attributes_set_after_construction(self):
        """A subclass can add fields it sets after GitDagBundle.__init__ to the bundle's log context."""

        class TeamGitDagBundle(GitDagBundle):
            def __init__(self, *, team: str, **kwargs) -> None:
                super().__init__(**kwargs)
                self.team = team

            def _get_log_context(self) -> dict[str, Any]:
                return {**super()._get_log_context(), "team": self.team}

        bundle = TeamGitDagBundle(name="test", team="data", tracking_ref=GIT_DEFAULT_BRANCH)

        with structlog.testing.capture_logs() as logs:
            bundle._log.info("event")
        assert logs[0]["team"] == "data"
        assert logs[0]["bundle_name"] == "test"
        assert logs[0]["repo_path"] == bundle.repo_path

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_get_current_version(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)

        bundle.initialize()

        assert _version_str(bundle.get_current_version()) == repo.head.commit.hexsha

        assert_repo_is_closed(bundle)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_get_specific_version(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        starting_commit = repo.head.commit

        # Add new file to the repo
        file_path = repo_path / "new_test.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path])
        repo.index.commit("Another commit")

        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_HTTPS,
            version=starting_commit.hexsha,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle.initialize()

        assert _version_str(bundle.get_current_version()) == starting_commit.hexsha

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py"} == files_in_repo

        assert_repo_is_closed(bundle)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_get_tag_version(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        starting_commit = repo.head.commit

        # add tag
        repo.create_tag("test")

        # Add new file to the repo
        file_path = repo_path / "new_test.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path])
        repo.index.commit("Another commit")

        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_HTTPS,
            version="test",
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == starting_commit.hexsha

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py"} == files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_get_latest(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        starting_commit = repo.head.commit

        file_path = repo_path / "new_test.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path])
        repo.index.commit("Another commit")

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        bundle.initialize()

        assert _version_str(bundle.get_current_version()) != starting_commit.hexsha

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py", "new_test.py"} == files_in_repo

        assert_repo_is_closed(bundle)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_removes_git_dir_for_versioned_bundle_by_default(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        starting_commit = repo.head.commit

        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_HTTPS,
            version=starting_commit.hexsha,
            tracking_ref=GIT_DEFAULT_BRANCH,
        )
        bundle.initialize()

        assert not (bundle.repo_path / ".git").exists()

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py"} == files_in_repo

        assert_repo_is_closed(bundle)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_keeps_git_dir_when_disabled(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        starting_commit = repo.head.commit

        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_HTTPS,
            version=starting_commit.hexsha,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle.initialize()

        assert (bundle.repo_path / ".git").exists()
        assert _version_str(bundle.get_current_version()) == starting_commit.hexsha

        assert_repo_is_closed(bundle)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_second_initialize_reuses_pruned_worktree_without_recloning(self, mock_githook, git_repo):
        """When version path exists without .git (pruned), second initialize() uses it and does not re-clone."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        starting_commit = repo.head.commit
        version = starting_commit.hexsha
        bundle_name = "test_pruned_reuse"

        # First init: clone and prune (default)
        bundle1 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version=version,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=True,
        )
        bundle1.initialize()
        assert not (bundle1.repo_path / ".git").exists()
        assert _version_str(bundle1.get_current_version()) == version
        version_path = bundle1.repo_path

        # Second init: same name and version; should detect pruned worktree and skip clone
        with patch.object(GitDagBundle, "_clone_repo_if_required", autospec=True) as mock_clone:
            bundle2 = GitDagBundle(
                name=bundle_name,
                git_conn_id=CONN_HTTPS,
                version=version,
                tracking_ref=GIT_DEFAULT_BRANCH,
                prune_dotgit_folder=True,
            )
            bundle2.initialize()
            mock_clone.assert_not_called()

        assert bundle2.repo_path == version_path
        assert _version_str(bundle2.get_current_version()) == version
        files_in_repo = {f.name for f in bundle2.path.iterdir() if f.is_file()}
        assert {"test_dag.py"} == files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_second_initialize_skips_clone_when_local_repo_has_version(self, mock_githook, git_repo):
        """When the local repo already has the correct version checked out (with .git intact), skip re-cloning."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        version = repo.head.commit.hexsha
        bundle_name = "test_version_reuse"

        # Clone with prune_dotgit_folder=False so .git is preserved
        bundle1 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version=version,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle1.initialize()
        assert (bundle1.repo_path / ".git").exists()
        assert _version_str(bundle1.get_current_version()) == version

        # Should detect local repo has correct version and skip clone
        with (
            patch.object(GitDagBundle, "_clone_bare_repo_if_required", autospec=True) as mock_bare_clone,
            patch.object(GitDagBundle, "_clone_repo_if_required", autospec=True) as mock_clone,
        ):
            bundle2 = GitDagBundle(
                name=bundle_name,
                git_conn_id=CONN_HTTPS,
                version=version,
                tracking_ref=GIT_DEFAULT_BRANCH,
                prune_dotgit_folder=False,
            )
            bundle2.initialize()
            mock_bare_clone.assert_not_called()
            mock_clone.assert_not_called()

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_initialize_with_different_versions_creates_separate_repos(self, mock_githook, git_repo):
        """Initializing the same bundle with different versions creates separate repos, each at the requested version."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        first_commit = repo.head.commit.hexsha

        # Add a second commit
        file_path = repo_path / "new_file.py"
        with open(file_path, "w") as f:
            f.write("new content")
        repo.index.add([file_path])
        repo.index.commit("Second commit")
        second_commit = repo.head.commit.hexsha

        bundle_name = "test_version_mismatch"

        # First init: clone at second_commit
        bundle1 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version=second_commit,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle1.initialize()
        assert _version_str(bundle1.get_current_version()) == second_commit

        # Second init with first_commit: different version means different repo_path
        bundle2 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version=first_commit,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle2.initialize()
        assert _version_str(bundle2.get_current_version()) == first_commit
        assert bundle1.repo_path != bundle2.repo_path

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_local_repo_has_version_returns_false_when_head_mismatches(self, mock_githook, git_repo):
        """When the local repo exists at the version path but HEAD doesn't match, _local_repo_has_version returns False."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        first_commit = repo.head.commit.hexsha

        # Add a second commit
        file_path = repo_path / "new_file.py"
        with open(file_path, "w") as f:
            f.write("new content")
        repo.index.add([file_path])
        repo.index.commit("Second commit")
        second_commit = repo.head.commit.hexsha

        bundle_name = "test_wrong_head"

        # Clone at second_commit with .git preserved
        bundle = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version=second_commit,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == second_commit
        assert bundle._local_repo_has_version() is True

        # Mutate the cloned repo's HEAD to point at first_commit so HEAD != version
        cloned_repo = Repo(bundle.repo_path)
        cloned_repo.head.reset(first_commit, index=True, working_tree=True)
        cloned_repo.close()

        # Same bundle config but now HEAD doesn't match version — should return False
        assert bundle._local_repo_has_version() is False

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_skip_path_resolves_hexsha_when_version_is_tag(self, mock_githook, git_repo):
        """When the skip path is taken and version is a tag, get_current_version() returns the resolved hexsha."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        hexsha = repo.head.commit.hexsha
        repo.create_tag("v1.0")

        bundle_name = "test_tag_resolution"

        bundle1 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version="v1.0",
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle1.initialize()
        assert _version_str(bundle1.get_current_version()) == hexsha

        # Re-initialize: should take the skip path but still resolve to hexsha
        bundle2 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version="v1.0",
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        with (
            patch.object(GitDagBundle, "_clone_bare_repo_if_required", autospec=True) as mock_bare_clone,
            patch.object(GitDagBundle, "_clone_repo_if_required", autospec=True) as mock_clone,
        ):
            bundle2.initialize()
            mock_bare_clone.assert_not_called()
            mock_clone.assert_not_called()
        assert _version_str(bundle2.get_current_version()) == hexsha

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_skip_path_cleans_dirty_working_tree(self, mock_githook, git_repo):
        """The fast-path discards working-tree mutations left by previous task runs."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        version = repo.head.commit.hexsha
        bundle_name = "test_dirty_tree"

        bundle1 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version=version,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle1.initialize()

        # Simulate a dirty tree: modify a tracked file and add an untracked file.
        tracked = bundle1.repo_path / "test_dag.py"
        tracked.write_text("mutated by a previous task")
        untracked = bundle1.repo_path / "leftover.txt"
        untracked.write_text("leftover")

        bundle2 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version=version,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle2.initialize()

        # Tracked file is restored, untracked file is removed.
        assert tracked.read_text() != "mutated by a previous task"
        assert not untracked.exists()

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_skip_path_prunes_dotgit_when_config_flipped(self, mock_githook, git_repo):
        """If prune_dotgit_folder is True but a prior run left .git intact, the fast-path prunes it."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        version = repo.head.commit.hexsha
        bundle_name = "test_prune_flip"

        # First init keeps .git
        bundle1 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version=version,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle1.initialize()
        assert (bundle1.repo_path / ".git").exists()

        # Second init flips config to prune; fast-path should honor it
        bundle2 = GitDagBundle(
            name=bundle_name,
            git_conn_id=CONN_HTTPS,
            version=version,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=True,
        )
        bundle2.initialize()
        assert not (bundle2.repo_path / ".git").exists()

    @pytest.mark.parametrize(
        "amend",
        [
            True,
            False,
        ],
    )
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh(self, mock_githook, git_repo, amend):
        """Ensure that the bundle refresh works when tracking a branch, with a new commit and amending the commit"""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        starting_commit = repo.head.commit

        with repo.config_writer() as writer:
            writer.set_value("user", "name", "Test User")
            writer.set_value("user", "email", "test@example.com")

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        bundle.initialize()

        assert _version_str(bundle.get_current_version()) == starting_commit.hexsha

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py"} == files_in_repo

        file_path = repo_path / "new_test.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path])
        commit = repo.git.commit(amend=amend, message="Another commit")

        bundle.refresh()

        assert _version_str(bundle.get_current_version())[:6] in commit

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py", "new_test.py"} == files_in_repo

        assert_repo_is_closed(bundle)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_tag(self, mock_githook, git_repo):
        """Ensure that the bundle refresh works when tracking a tag"""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        starting_commit = repo.head.commit

        # add tag
        repo.create_tag("test123")

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="test123")
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == starting_commit.hexsha

        # Add new file to the repo
        file_path = repo_path / "new_test.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path])
        commit = repo.index.commit("Another commit")

        # update tag
        repo.create_tag("test123", force=True)

        bundle.refresh()

        assert _version_str(bundle.get_current_version()) == commit.hexsha

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py", "new_test.py"} == files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_tag_force_pushed_to_unrelated_commit(self, mock_githook, git_repo):
        """Ensure that refresh follows a tag moved to an unrelated commit."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        repo.create_tag("release")
        initial_commit = repo.head.commit

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="release")
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == initial_commit.hexsha

        repo.git.checkout("--orphan", "new-branch")
        repo.git.rm("-rf", ".")

        new_file = repo_path / "new_file.py"
        new_file.write_text("unrelated content")
        repo.index.add([new_file])
        unrelated_commit = repo.index.commit("Unrelated commit")

        repo.create_tag("release", force=True)

        bundle.refresh()

        assert _version_str(bundle.get_current_version()) == unrelated_commit.hexsha

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"new_file.py"} == files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_branch_force_pushed_to_unrelated_commit(self, mock_githook, git_repo):
        """Ensure that refresh follows a branch force-pushed to an unrelated commit."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        # Create a second branch to track
        repo.create_head("release")
        initial_commit = repo.head.commit

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="release")
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == initial_commit.hexsha

        # Force-push "release" to an orphan commit
        repo.git.checkout("--orphan", "temp-orphan")
        repo.git.rm("-rf", ".")

        new_file = repo_path / "branch_new.py"
        new_file.write_text("unrelated branch content")
        repo.index.add([new_file])
        unrelated_commit = repo.index.commit("Unrelated branch commit")

        # Point the release branch to this orphan commit
        repo.git.branch("-f", "release", unrelated_commit.hexsha)

        bundle.refresh()

        assert _version_str(bundle.get_current_version()) == unrelated_commit.hexsha

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"branch_new.py"} == files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_tag_moved_forward_and_backward(self, mock_githook, git_repo):
        """Ensure refresh follows a tag moved forward then backward across refreshes."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        commit_a = repo.head.commit
        repo.create_tag("moving")

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="moving")
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == commit_a.hexsha

        # Move tag forward to commit B
        file_b = repo_path / "file_b.py"
        file_b.write_text("commit b content")
        repo.index.add([file_b])
        commit_b = repo.index.commit("Commit B")
        repo.create_tag("moving", force=True)

        bundle.refresh()
        assert _version_str(bundle.get_current_version()) == commit_b.hexsha
        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py", "file_b.py"} == files_in_repo

        # Move tag backward to commit A
        repo.create_tag("moving", ref=commit_a, force=True)

        bundle.refresh()
        assert _version_str(bundle.get_current_version()) == commit_a.hexsha
        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py"} == files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_tracking_ref_commit_sha_rollback(self, mock_githook, git_repo):
        """Ensure tracking_ref accepts a full commit SHA, and rolling back to an
        already-local SHA succeeds after a config-driven bundle re-creation.
        """
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        first_commit = repo.head.commit

        file_path = repo_path / "new_test.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path])
        second_commit = repo.index.commit("Another commit")

        # Initial deploy pinned to the second commit's SHA; both commits are already
        # fetched into local storage since the origin repo had them at clone time.
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=second_commit.hexsha)
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == second_commit.hexsha
        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py", "new_test.py"} == files_in_repo
        assert_repo_is_closed(bundle)

        # Rollback: config change re-creates the bundle pointed back at the first commit's
        # SHA. That commit's objects are already in local storage, so it succeeds.
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=first_commit.hexsha)
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == first_commit.hexsha
        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py"} == files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_tracking_ref_commit_sha_promote_fails_without_clearing_storage(self, mock_githook, git_repo):
        """A SHA created after the bundle's local storage was first populated can't be
        promoted to in-place: the working clone never fetches it before checkout.

        This documents a known limitation rather than desired behavior -- it should start
        passing once the fix tracked at https://github.com/apache/airflow/issues/71388 lands,
        at which point this test should be updated to assert success instead.
        """
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        first_commit = repo.head.commit

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=first_commit.hexsha)
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == first_commit.hexsha
        assert_repo_is_closed(bundle)

        # Created after the bundle's local storage already exists.
        file_path = repo_path / "new_test.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path])
        second_commit = repo.index.commit("Another commit")

        # Promote in-place: config change re-creates the bundle against the same local
        # storage. The new commit's objects were never fetched into the working clone.
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=second_commit.hexsha)
        with pytest.raises(GitCommandError, match="reference is not a tree|unable to read tree"):
            bundle.initialize()

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_tracking_ref_commit_sha_promote_succeeds_with_fresh_storage(self, mock_githook, git_repo):
        """Promoting a SHA-pinned tracking_ref to a new commit succeeds once local storage
        is cleared (e.g. a fresh pod), since that re-clones from the updated bare mirror.
        """
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        first_commit = repo.head.commit

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=first_commit.hexsha)
        bundle.initialize()
        assert_repo_is_closed(bundle)

        file_path = repo_path / "new_test.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path])
        second_commit = repo.index.commit("Another commit")

        # Different bundle name -> fresh local storage, simulating a freshly started pod.
        bundle = GitDagBundle(name="test-fresh", git_conn_id=CONN_HTTPS, tracking_ref=second_commit.hexsha)
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == second_commit.hexsha
        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py", "new_test.py"} == files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_after_force_push_does_not_reclone(self, mock_githook, git_repo):
        """Refresh after force-push must fetch+reset, never clone."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        repo.create_tag("release")
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="release")
        bundle.initialize()

        # Force-push tag to orphan commit
        repo.git.checkout("--orphan", "orphan-branch")
        repo.git.rm("-rf", ".")
        new_file = repo_path / "orphan_file.py"
        new_file.write_text("orphan content")
        repo.index.add([new_file])
        unrelated_commit = repo.index.commit("Orphan commit")
        repo.create_tag("release", force=True)

        bare_repo_path = bundle.bare_repo_path
        working_repo_path = bundle.repo_path

        with mock.patch("airflow.providers.git.bundles.git.Repo.clone_from", autospec=True) as mock_clone:
            bundle.refresh()
            mock_clone.assert_not_called()

        # Repos were reused, not recreated
        assert bare_repo_path.exists()
        assert working_repo_path.exists()
        assert _version_str(bundle.get_current_version()) == unrelated_commit.hexsha

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_repeated_refreshes_after_force_push_stable(self, mock_githook, git_repo):
        """Repeated refreshes after a force-push remain stable."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        repo.create_tag("release")
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="release")
        bundle.initialize()

        # Force-push tag to orphan commit
        repo.git.checkout("--orphan", "orphan-branch")
        repo.git.rm("-rf", ".")
        new_file = repo_path / "stable_file.py"
        new_file.write_text("stable content")
        repo.index.add([new_file])
        new_commit = repo.index.commit("Stable orphan commit")
        repo.create_tag("release", force=True)

        # First refresh
        bundle.refresh()
        assert _version_str(bundle.get_current_version()) == new_commit.hexsha
        files_after_first = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"stable_file.py"} == files_after_first

        # Second refresh (no upstream changes)
        bundle.refresh()
        assert _version_str(bundle.get_current_version()) == new_commit.hexsha
        files_after_second = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"stable_file.py"} == files_after_second

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_reinitialize_reuses_repos_after_force_push(self, mock_githook, git_repo):
        """Re-initialization with a new bundle object reuses existing repos after force-push."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        repo.create_tag("release")
        bundle1 = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="release")
        bundle1.initialize()

        # Force-push tag to orphan commit
        repo.git.checkout("--orphan", "orphan-branch")
        repo.git.rm("-rf", ".")
        new_file = repo_path / "reinit_file.py"
        new_file.write_text("reinit content")
        repo.index.add([new_file])
        new_commit = repo.index.commit("Reinit orphan commit")
        repo.create_tag("release", force=True)

        bundle1.refresh()
        assert _version_str(bundle1.get_current_version()) == new_commit.hexsha

        # Simulate DAG processor restart: new bundle object, same name
        bundle2 = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="release")
        with mock.patch("airflow.providers.git.bundles.git.Repo.clone_from", autospec=True) as mock_clone:
            bundle2.initialize()
            mock_clone.assert_not_called()

        assert _version_str(bundle2.get_current_version()) == new_commit.hexsha
        files_in_repo = {f.name for f in bundle2.path.iterdir() if f.is_file()}
        assert {"reinit_file.py"} == files_in_repo

        assert_repo_is_closed(bundle2)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_head(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        repo.create_head("test")
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="test")
        bundle.initialize()
        assert bundle.repo.head.ref.name == "test"

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_version_not_found(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_HTTPS,
            version="not_found",
            tracking_ref=GIT_DEFAULT_BRANCH,
        )

        with pytest.raises(AirflowException, match="Version not_found not found in the repository"):
            bundle.initialize()

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_subdir(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        subdir = "somesubdir"
        subdir_path = repo_path / subdir
        subdir_path.mkdir()

        file_path = subdir_path / "some_new_file.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path])
        repo.index.commit("Initial commit")

        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_HTTPS,
            tracking_ref=GIT_DEFAULT_BRANCH,
            subdir=subdir,
        )
        bundle.initialize()

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert str(bundle.path).endswith(subdir)
        assert {"some_new_file.py"} == files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_sparse_checkout(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        subdir = "some/subdir"
        subdir_path = repo_path / subdir
        subdir_path.mkdir(parents=True)
        file_path = subdir_path / "some_relevant_file.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        otherdir = "other/dir"
        otherdir_path = repo_path / otherdir
        otherdir_path.mkdir(parents=True)
        otherfile_path = otherdir_path / "some_other_file.py"
        with open(otherfile_path, "w") as f:
            f.write("hello world")

        repo.index.add([file_path, otherfile_path])
        repo.index.commit("Other commit")

        bundle = GitDagBundle(
            name="test-sparse",
            git_conn_id=CONN_HTTPS,
            tracking_ref=GIT_DEFAULT_BRANCH,
            sparse_dirs=[subdir],
        )
        bundle.initialize()

        files_in_repo = {f.name for f in bundle.path.glob("**/*.py") if f.is_file()}
        assert "some_other_file.py" not in files_in_repo
        assert "some_relevant_file.py" in files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_sparse_checkout_with_version_prunes_dotgit(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        subdir = "some/subdir"
        subdir_path = repo_path / subdir
        subdir_path.mkdir(parents=True)
        file_path = subdir_path / "some_relevant_file.py"
        with open(file_path, "w") as f:
            f.write("hello world")
        otherdir = "other/dir"
        otherdir_path = repo_path / otherdir
        otherdir_path.mkdir(parents=True)
        otherfile_path = otherdir_path / "some_other_file.py"
        with open(otherfile_path, "w") as f:
            f.write("hello world")
        repo.index.add([file_path, otherfile_path])
        commit = repo.index.commit("Other commit")
        bundle = GitDagBundle(
            name="test-sparse-version",
            git_conn_id=CONN_HTTPS,
            tracking_ref=GIT_DEFAULT_BRANCH,
            version=commit.hexsha,
            sparse_dirs=[subdir],
        )
        bundle.initialize()
        files_in_repo = {f.name for f in bundle.path.glob("**/*.py") if f.is_file()}
        assert "some_other_file.py" not in files_in_repo
        assert "some_relevant_file.py" in files_in_repo
        assert not (bundle.path / ".git").exists()

    def test_raises_when_no_repo_url(self):
        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_NO_REPO_URL,
            tracking_ref=GIT_DEFAULT_BRANCH,
        )
        with pytest.raises(AirflowException, match=f"Connection {CONN_NO_REPO_URL} doesn't have a host url"):
            bundle.initialize()

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_with_path_as_repo_url(self, mock_gitRepo, mock_githook):
        mock_gitRepo.clone_from.side_effect = _clone_from_creating_target
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}
        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_ONLY_PATH,
            tracking_ref=GIT_DEFAULT_BRANCH,
        )
        bundle.initialize()
        assert mock_gitRepo.clone_from.call_count == 2
        # Once in the staging clone, once more in _initialize, where it is a no-op on a fresh clone
        assert mock_gitRepo.return_value.git.checkout.call_count == 2

    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_refresh_with_git_connection(self, mock_gitRepo):
        mock_gitRepo.clone_from.side_effect = _clone_from_creating_target
        bundle = GitDagBundle(
            name="test",
            git_conn_id="git_default",
            tracking_ref=GIT_DEFAULT_BRANCH,
        )
        bundle.initialize()
        # 1 in _clone_bare_repo_if_required, 1 in refresh() for bare repo, 1 in refresh() for working repo
        assert mock_gitRepo.return_value.remotes.origin.fetch.call_count == 3
        mock_gitRepo.return_value.remotes.origin.fetch.reset_mock()
        bundle.refresh()
        assert mock_gitRepo.return_value.remotes.origin.fetch.call_count == 2

    @pytest.mark.parametrize(
        ("repo_url", "extra_conn_kwargs", "expected_url"),
        [
            ("git@github.com:apache/airflow.git", None, "https://github.com/apache/airflow/tree/0f0f0f"),
            ("git@github.com:apache/airflow", None, "https://github.com/apache/airflow/tree/0f0f0f"),
            (
                "git@github.com:apache/airflow.github.io.git",
                None,
                "https://github.com/apache/airflow.github.io/tree/0f0f0f",
            ),
            ("https://github.com/apache/airflow", None, "https://github.com/apache/airflow/tree/0f0f0f"),
            ("https://github.com/apache/airflow.git", None, "https://github.com/apache/airflow/tree/0f0f0f"),
            ("git@gitlab.com:apache/airflow.git", None, "https://gitlab.com/apache/airflow/-/tree/0f0f0f"),
            ("git@bitbucket.org:apache/airflow.git", None, "https://bitbucket.org/apache/airflow/src/0f0f0f"),
            (
                "git@myorg.github.com:apache/airflow.git",
                None,
                "https://myorg.github.com/apache/airflow/tree/0f0f0f",
            ),
            (
                "https://myorg.github.com/apache/airflow.git",
                None,
                "https://myorg.github.com/apache/airflow/tree/0f0f0f",
            ),
            ("/dev/null", None, None),
            ("file:///dev/null", None, None),
            (
                "https://github.com/apache/airflow",
                {"password": "abc123"},
                "https://github.com/apache/airflow/tree/0f0f0f",
            ),
            (
                "https://github.com/apache/airflow",
                {"login": "abc123"},
                "https://github.com/apache/airflow/tree/0f0f0f",
            ),
            (
                "https://github.com/apache/airflow",
                {"login": "abc123", "password": "def456"},
                "https://github.com/apache/airflow/tree/0f0f0f",
            ),
            (
                "https://github.com:443/apache/airflow",
                None,
                "https://github.com:443/apache/airflow/tree/0f0f0f",
            ),
            (
                "https://github.com:443/apache/airflow",
                {"password": "abc123"},
                "https://github.com:443/apache/airflow/tree/0f0f0f",
            ),
        ],
    )
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_view_url(
        self, mock_gitrepo, repo_url, extra_conn_kwargs, expected_url, create_connection_without_db
    ):
        create_connection_without_db(
            Connection(
                conn_id="my_git_connection",
                host=repo_url,
                conn_type="git",
                extra={"strict_host_key_checking": "accept-new"},
                **(extra_conn_kwargs or {}),
            )
        )
        bundle = GitDagBundle(
            name="test",
            git_conn_id="my_git_connection",
            tracking_ref="main",
        )
        bundle.initialize = mock.create_autospec(bundle.initialize)
        view_url = bundle.view_url("0f0f0f")
        assert view_url == expected_url
        bundle.initialize.assert_not_called()

    @pytest.mark.parametrize(
        ("repo_url", "extra_conn_kwargs", "expected_url"),
        [
            (
                "git@github.com:apache/airflow.git",
                None,
                "https://github.com/apache/airflow/tree/0f0f0f/subdir",
            ),
            ("git@github.com:apache/airflow", None, "https://github.com/apache/airflow/tree/0f0f0f/subdir"),
            (
                "https://github.com/apache/airflow",
                None,
                "https://github.com/apache/airflow/tree/0f0f0f/subdir",
            ),
            (
                "https://github.com/apache/airflow.git",
                None,
                "https://github.com/apache/airflow/tree/0f0f0f/subdir",
            ),
            (
                "git@gitlab.com:apache/airflow.git",
                None,
                "https://gitlab.com/apache/airflow/-/tree/0f0f0f/subdir",
            ),
            (
                "git@bitbucket.org:apache/airflow.git",
                None,
                "https://bitbucket.org/apache/airflow/src/0f0f0f/subdir",
            ),
            (
                "git@myorg.github.com:apache/airflow.git",
                None,
                "https://myorg.github.com/apache/airflow/tree/0f0f0f/subdir",
            ),
            (
                "https://myorg.github.com/apache/airflow.git",
                None,
                "https://myorg.github.com/apache/airflow/tree/0f0f0f/subdir",
            ),
            (
                "https://github.com/apache/airflow",
                {"password": "abc123"},
                "https://github.com/apache/airflow/tree/0f0f0f/subdir",
            ),
            (
                "https://github.com/apache/airflow",
                {"login": "abc123"},
                "https://github.com/apache/airflow/tree/0f0f0f/subdir",
            ),
            (
                "https://github.com/apache/airflow",
                {"login": "abc123", "password": "def456"},
                "https://github.com/apache/airflow/tree/0f0f0f/subdir",
            ),
            (
                "https://github.com:443/apache/airflow",
                None,
                "https://github.com:443/apache/airflow/tree/0f0f0f/subdir",
            ),
            (
                "https://github.com:443/apache/airflow",
                {"password": "abc123"},
                "https://github.com:443/apache/airflow/tree/0f0f0f/subdir",
            ),
        ],
    )
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_view_url_subdir(
        self, mock_gitrepo, repo_url, extra_conn_kwargs, expected_url, create_connection_without_db
    ):
        create_connection_without_db(
            Connection(
                conn_id="git_default",
                host=repo_url,
                conn_type="git",
                extra={"strict_host_key_checking": "accept-new"},
                **(extra_conn_kwargs or {}),
            )
        )
        bundle = GitDagBundle(
            name="test",
            tracking_ref="main",
            subdir="subdir",
            git_conn_id="git_default",
        )
        bundle.initialize = mock.create_autospec(bundle.initialize)
        view_url = bundle.view_url("0f0f0f")
        assert view_url == expected_url
        bundle.initialize.assert_not_called()

    @pytest.mark.skipif(not AIRFLOW_V_3_1_PLUS, reason="Airflow 3.0 does not support view_url_template")
    @pytest.mark.parametrize(
        ("repo_url", "extra_conn_kwargs", "expected_url"),
        [
            (
                "git@github.com:apache/airflow.git",
                None,
                "https://github.com/apache/airflow/tree/{version}/subdir",
            ),
            (
                "git@github.com:apache/airflow",
                None,
                "https://github.com/apache/airflow/tree/{version}/subdir",
            ),
            (
                "https://github.com/apache/airflow",
                None,
                "https://github.com/apache/airflow/tree/{version}/subdir",
            ),
            (
                "https://github.com/apache/airflow.git",
                None,
                "https://github.com/apache/airflow/tree/{version}/subdir",
            ),
            (
                "git@gitlab.com:apache/airflow.git",
                None,
                "https://gitlab.com/apache/airflow/-/tree/{version}/subdir",
            ),
            (
                "git@bitbucket.org:apache/airflow.git",
                None,
                "https://bitbucket.org/apache/airflow/src/{version}/subdir",
            ),
            (
                "git@myorg.github.com:apache/airflow.git",
                None,
                "https://myorg.github.com/apache/airflow/tree/{version}/subdir",
            ),
            (
                "https://myorg.github.com/apache/airflow.git",
                None,
                "https://myorg.github.com/apache/airflow/tree/{version}/subdir",
            ),
            (
                "https://github.com/apache/airflow",
                {"password": "abc123"},
                "https://github.com/apache/airflow/tree/{version}/subdir",
            ),
            (
                "https://github.com/apache/airflow",
                {"login": "abc123"},
                "https://github.com/apache/airflow/tree/{version}/subdir",
            ),
            (
                "https://github.com/apache/airflow",
                {"login": "abc123", "password": "def456"},
                "https://github.com/apache/airflow/tree/{version}/subdir",
            ),
            (
                "https://github.com:443/apache/airflow",
                None,
                "https://github.com:443/apache/airflow/tree/{version}/subdir",
            ),
            (
                "https://github.com:443/apache/airflow",
                {"password": "abc123"},
                "https://github.com:443/apache/airflow/tree/{version}/subdir",
            ),
        ],
    )
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_view_url_template_subdir(
        self, mock_gitrepo, repo_url, extra_conn_kwargs, expected_url, create_connection_without_db
    ):
        create_connection_without_db(
            Connection(
                conn_id="git_default",
                host=repo_url,
                conn_type="git",
                extra={"strict_host_key_checking": "accept-new"},
                **(extra_conn_kwargs or {}),
            )
        )
        bundle = GitDagBundle(
            name="test",
            tracking_ref="main",
            subdir="subdir",
            git_conn_id="git_default",
        )
        bundle.initialize = mock.create_autospec(bundle.initialize)
        view_url_template = bundle.view_url_template()
        assert view_url_template == expected_url
        bundle.initialize.assert_not_called()

    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_view_url_returns_none_when_no_version_in_view_url(self, mock_gitrepo):
        bundle = GitDagBundle(
            name="test",
            tracking_ref="main",
        )
        view_url = bundle.view_url(None)
        assert view_url is None

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_clone_bare_repo_git_command_error(self, mock_githook):
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}

        with mock.patch("airflow.providers.git.bundles.git.Repo.clone_from", autospec=True) as mock_clone:
            mock_clone.side_effect = GitCommandError("clone", "Simulated error")
            bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="main")
            with pytest.raises(
                RuntimeError,
                match=re.escape("Error cloning repository"),
            ):
                bundle.initialize()

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_clone_repo_no_such_path_error(self, mock_githook):
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}

        with mock.patch(
            "airflow.providers.git.bundles.git.os.path.exists", autospec=True, return_value=False
        ):
            with mock.patch("airflow.providers.git.bundles.git.Repo.clone_from", autospec=True) as mock_clone:
                mock_clone.side_effect = NoSuchPathError("Path not found")
                bundle = GitDagBundle(name="test", tracking_ref="main")
                with pytest.raises(FileNotFoundError) as exc_info:
                    bundle._clone_repo_if_required()

                assert str(exc_info.value) == f"Repository path: {bundle.bare_repo_path} not found"

    @patch.dict(os.environ, {"AIRFLOW_CONN_MY_TEST_GIT": '{"host": "something", "conn_type": "git"}'})
    @pytest.mark.parametrize(
        ("conn_id", "repo_url", "expected_hook_type", "exception_expected"),
        [
            ("my_test_git", None, GitHook, False),
            ("something-else", None, None, True),
            ("something-else", "https://github.com/apache/airflow.git", None, False),
        ],
    )
    def test_repo_url_access_missing_connection_raises_exception(
        self, conn_id, repo_url, expected_hook_type, exception_expected
    ):
        if exception_expected:
            with pytest.raises(Exception, match="The conn_id `something-else` isn't defined"):
                GitDagBundle(
                    name="testa",
                    tracking_ref="main",
                    git_conn_id=conn_id,
                    repo_url=repo_url,
                )
        else:
            bundle = GitDagBundle(
                name="testa",
                tracking_ref="main",
                git_conn_id=conn_id,
                repo_url=repo_url,
            )
            if expected_hook_type is None:
                assert bundle.hook is None
            else:
                assert isinstance(bundle.hook, expected_hook_type)

    def test_public_repository_works_without_connection(self):
        """Test that public repositories work without any connection defined."""
        bundle = GitDagBundle(
            name="public-repo",
            tracking_ref="main",
            repo_url="https://github.com/apache/airflow.git",
            git_conn_id="nonexistent_connection",
        )
        assert bundle.hook is None
        assert bundle.repo_url == "https://github.com/apache/airflow.git"

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_lock_used(self, mock_githook, git_repo):
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        with mock.patch("airflow.providers.git.bundles.git.GitDagBundle.lock", autospec=True) as mock_lock:
            bundle.initialize()
            assert mock_lock.call_count == 2  # both initialize and refresh

    @pytest.mark.parametrize(
        ("conn_json", "repo_url", "expected"),
        [
            (
                {"host": "git@github.com:apache/airflow.git"},
                "git@github.com:apache/hello.git",
                "git@github.com:apache/hello.git",
            ),
            ({"host": "git@github.com:apache/airflow.git"}, None, "git@github.com:apache/airflow.git"),
            ({}, "git@github.com:apache/hello.git", "git@github.com:apache/hello.git"),
        ],
    )
    def test_repo_url_precedence(self, conn_json, repo_url, expected):
        conn_str = json.dumps({**conn_json, "extra": {"strict_host_key_checking": "accept-new"}})
        with patch.dict(os.environ, {"AIRFLOW_CONN_MY_TEST_GIT": conn_str}):
            bundle = GitDagBundle(
                name="test",
                tracking_ref="main",
                git_conn_id="my_test_git",
                repo_url=repo_url,
            )
            assert bundle.repo_url == expected

    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_clone_passes_env_from_githook(self, mock_gitRepo):
        def _fake_clone_from(*_, **kwargs):
            if "env" not in kwargs:
                raise GitCommandError("git", 128, "Permission denied")
            return types.SimpleNamespace()

        EXPECTED_ENV = {"GIT_SSH_COMMAND": "ssh -i /id_rsa -o StrictHostKeyChecking=no"}

        mock_gitRepo.clone_from.side_effect = _fake_clone_from
        # Mock needs to support the fetch operation called in _clone_bare_repo_if_required
        mock_repo_instance = mock.MagicMock(spec=Repo)
        mock_gitRepo.return_value = mock_repo_instance

        with mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True) as mock_githook:
            mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
            mock_githook.return_value.env = EXPECTED_ENV

            bundle = GitDagBundle(
                name="my_repo",
                git_conn_id="git_default",
                repo_url="git@github.com:apache/airflow.git",
                tracking_ref="main",
            )
            bundle._clone_bare_repo_if_required()
            _, kwargs = mock_gitRepo.clone_from.call_args
            assert kwargs["env"] == EXPECTED_ENV

    def test_refresh_propagates_token_credential_env_to_fetch_and_submodules(
        self, create_connection_without_db
    ):
        token = "tok$with'quote"
        conn_id = "my_git_conn_token_refresh"
        create_connection_without_db(
            Connection(
                conn_id=conn_id,
                host=AIRFLOW_HTTPS_URL,
                login="token_user",
                password=token,
                conn_type="git",
            )
        )

        bundle = GitDagBundle(
            name="my_repo",
            git_conn_id=conn_id,
            tracking_ref=GIT_DEFAULT_BRANCH,
            submodules=True,
        )

        bundle.bare_repo = mock.MagicMock(spec=Repo)
        bundle.repo = mock.MagicMock(spec=Repo)

        origin_ref = mock.MagicMock(spec=RemoteReference)
        origin_ref.name = f"origin/{GIT_DEFAULT_BRANCH}"
        bundle.repo.remotes.origin.refs = [origin_ref]

        def _assert_token_env(*_, **__):
            assert os.environ["AIRFLOW_GIT_TOKEN"] == bundle.hook.env["AIRFLOW_GIT_TOKEN"]
            assert os.environ["GIT_CONFIG_VALUE_0"] == bundle.hook.env["GIT_CONFIG_VALUE_0"]
            assert os.environ["GIT_TERMINAL_PROMPT"] == "0"

        bundle.bare_repo.remotes.origin.fetch.side_effect = _assert_token_env
        bundle.repo.remotes.origin.fetch.side_effect = _assert_token_env
        bundle.repo.git.submodule.side_effect = _assert_token_env

        with mock.patch.dict(os.environ, {"GIT_TERMINAL_PROMPT": "1"}, clear=False):
            bundle.refresh()

            assert os.environ["GIT_TERMINAL_PROMPT"] == "1"
            assert "AIRFLOW_GIT_TOKEN" not in os.environ

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_bare_repo_remote_url_is_rewritten_when_credentials_are_stored(self, mock_githook, git_repo):
        repo_path, _ = git_repo
        mock_githook.return_value.repo_url = str(repo_path)
        mock_githook.return_value.env = {}

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        bundle.initialize()

        bare_config = bundle.bare_repo_path / "config"
        stale_repo = Repo(bundle.bare_repo_path)
        stale_repo.remotes.origin.set_url(f"https://user:{ACCESS_TOKEN}@github.com/apache/airflow.git")
        stale_repo.close()
        assert ACCESS_TOKEN in bare_config.read_text()

        # A restart on the upgraded version is what has to clean the bundle up. The fetch is
        # patched out because an unrewritten remote would reach for the real host over the network.
        upgraded = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        with mock.patch.object(GitDagBundle, "_fetch_bare_repo", autospec=True):
            upgraded._clone_bare_repo_if_required()

        assert ACCESS_TOKEN not in bare_config.read_text()
        assert Repo(bundle.bare_repo_path).remotes.origin.url == str(repo_path)

    @pytest.mark.parametrize("prune_dotgit_folder", [True, False])
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_version_pinned_bundle_remote_url_is_rewritten_when_credentials_are_stored(
        self, mock_githook, prune_dotgit_folder, git_repo
    ):
        """A version-pinned bundle taking either _initialize() fast path never reaches
        _clone_bare_repo_if_required(), but must still have its bare repo's origin rewritten.
        """
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = str(repo_path)
        mock_githook.return_value.env = {}
        version = repo.head.commit.hexsha
        bundle_kwargs = {
            "name": "test",
            "git_conn_id": CONN_HTTPS,
            "version": version,
            "tracking_ref": GIT_DEFAULT_BRANCH,
            "prune_dotgit_folder": prune_dotgit_folder,
        }

        bundle = GitDagBundle(**bundle_kwargs)
        bundle.initialize()

        bare_config = bundle.bare_repo_path / "config"
        stale_repo = Repo(bundle.bare_repo_path)
        stale_repo.remotes.origin.set_url(f"https://user:{ACCESS_TOKEN}@github.com/apache/airflow.git")
        stale_repo.close()
        assert ACCESS_TOKEN in bare_config.read_text()

        upgraded = GitDagBundle(**bundle_kwargs)
        with mock.patch.object(GitDagBundle, "_clone_bare_repo_if_required", autospec=True) as mock_clone:
            upgraded.initialize()
            mock_clone.assert_not_called()

        assert ACCESS_TOKEN not in bare_config.read_text()
        assert Repo(bundle.bare_repo_path).remotes.origin.url == str(repo_path)

    @pytest.mark.skipif(
        not AIRFLOW_V_3_1_PLUS, reason="Airflow 3.0 has no structlog caplog to assert membership on"
    )
    @pytest.mark.parametrize("prune_dotgit_folder", [True, False])
    @pytest.mark.parametrize(
        "break_bare_repo",
        [
            # A git killed mid-write leaves this behind, and every later config write fails on it.
            pytest.param(lambda path: (path / "config.lock").touch(), id="config-locked"),
            # An unclean shutdown can leave the config zero-filled, which git cannot parse at all.
            pytest.param(lambda path: (path / "config").write_bytes(b"\x00" * 64), id="config-corrupt"),
        ],
    )
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_initialize_survives_a_bare_repo_that_cannot_be_rewritten(
        self, mock_githook, break_bare_repo, prune_dotgit_folder, git_repo, caplog
    ):
        """A bundle servable from disk must not fail just because the credential scrub could not run."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = str(repo_path)
        mock_githook.return_value.env = {}
        version = repo.head.commit.hexsha
        bundle_kwargs = {
            "name": "test",
            "git_conn_id": CONN_HTTPS,
            "version": version,
            "tracking_ref": GIT_DEFAULT_BRANCH,
            "prune_dotgit_folder": prune_dotgit_folder,
        }

        bundle = GitDagBundle(**bundle_kwargs)
        bundle.initialize()
        if prune_dotgit_folder:
            assert bundle._is_pruned_worktree() is True
        else:
            assert bundle._local_repo_has_version() is True

        stale_repo = Repo(bundle.bare_repo_path)
        stale_repo.remotes.origin.set_url(f"https://user:{ACCESS_TOKEN}@github.com/apache/airflow.git")
        stale_repo.close()
        break_bare_repo(bundle.bare_repo_path)

        upgraded = GitDagBundle(**bundle_kwargs)
        upgraded.initialize()

        assert upgraded.path.exists()
        assert (
            "Could not rewrite the bare repository origin, a credential may remain in "
            "cleartext in the bundle's bare/config"
        ) in caplog

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_relative_local_repo_url_keeps_the_origin_git_resolved(self, mock_githook, git_repo, monkeypatch):
        """git records an absolute origin for a local clone; replacing it breaks every later fetch."""
        repo_path, _ = git_repo
        monkeypatch.chdir(repo_path.parent)
        mock_githook.return_value.repo_url = repo_path.name
        mock_githook.return_value.env = {}

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        bundle.initialize()

        assert os.path.isabs(Repo(bundle.bare_repo_path).remotes.origin.url)
        bundle.refresh()

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_clone_path_recovers_when_the_origin_rewrite_fails(self, mock_githook, git_repo):
        """On the clone path a failed rewrite must drop the bare repo and re-clone it.

        ``_fetch_bare_repo`` is patched out so a fetch can never supply the recovery: without
        it, the still-credentialed stale origin would be fetched over the real network before
        the rewrite failure is even reached, leaving it ambiguous which one triggered the
        cleanup-and-retry.
        """
        repo_path, _ = git_repo
        mock_githook.return_value.repo_url = str(repo_path)
        mock_githook.return_value.env = {}

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        bundle.initialize()

        bare_config = bundle.bare_repo_path / "config"
        stale_repo = Repo(bundle.bare_repo_path)
        stale_repo.remotes.origin.set_url(f"https://user:{ACCESS_TOKEN}@github.com/apache/airflow.git")
        stale_repo.close()
        (bundle.bare_repo_path / "config.lock").touch()
        assert ACCESS_TOKEN in bare_config.read_text()

        upgraded = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        with mock.patch.object(GitDagBundle, "_fetch_bare_repo", autospec=True):
            upgraded._clone_bare_repo_if_required()

        assert ACCESS_TOKEN not in bare_config.read_text()

    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_clone_passes_token_credential_env_to_gitpython(self, mock_gitRepo, create_connection_without_db):
        conn_id = "my_git_conn_token_clone"
        create_connection_without_db(
            Connection(
                conn_id=conn_id,
                host=AIRFLOW_HTTPS_URL,
                login="token_user",
                password=ACCESS_TOKEN,
                conn_type="git",
            )
        )

        bundle = GitDagBundle(name="my_repo", git_conn_id=conn_id, tracking_ref=GIT_DEFAULT_BRANCH)

        with bundle.hook.configure_hook_env():
            bundle._clone_bare_repo_if_required()
            _, kwargs = mock_gitRepo.clone_from.call_args
            assert kwargs["env"]["GIT_CONFIG_VALUE_0"] == ""
            helper_path = shlex.split(kwargs["env"]["GIT_CONFIG_VALUE_1"][1:])[0]
            assert kwargs["env"]["GIT_TERMINAL_PROMPT"] == "0"
            assert kwargs["env"]["AIRFLOW_GIT_TOKEN"] == ACCESS_TOKEN
            assert os.path.exists(helper_path)

        assert not os.path.exists(helper_path)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.shutil", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.os.path.exists", autospec=True)
    def test_clone_bare_repo_invalid_repository_error_retry(self, mock_exists, mock_shutil, mock_githook):
        """Test that InvalidGitRepositoryError triggers cleanup and retry."""
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}

        # Set up exists to return True for the bare repo path (simulating corrupted repo exists)
        mock_exists.return_value = True

        with mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True) as mock_repo_class:
            # First call to Repo() raises InvalidGitRepositoryError, second call succeeds
            mock_repo_class.side_effect = [
                InvalidGitRepositoryError("Invalid git repository"),
                mock.MagicMock(spec=Repo),  # Second attempt succeeds
            ]

            # Mock successful clone_from for the retry attempt
            mock_repo_class.clone_from.return_value = mock_repo_class.return_value

            bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="main")

            # This should not raise an exception due to retry logic
            bundle._clone_bare_repo_if_required()

            # Verify cleanup was called
            mock_shutil.rmtree.assert_called_once_with(bundle.bare_repo_path)

            # Verify Repo was called twice (failed attempt + retry)
            assert mock_repo_class.call_count == 2

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.shutil", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.os.path.exists", autospec=True)
    def test_clone_bare_repo_invalid_repository_error_retry_fails(
        self, mock_exists, mock_shutil, mock_githook
    ):
        """Test that InvalidGitRepositoryError after retry is re-raised (wrapped in AirflowException by caller)."""
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}
        mock_githook.return_value.uses_github_app_auth = False

        # Set up exists to return True for the bare repo path
        mock_exists.return_value = True

        with mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True) as mock_repo_class:
            # Both calls to Repo() raise InvalidGitRepositoryError
            mock_repo_class.side_effect = InvalidGitRepositoryError("Invalid git repository")

            bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="main")

            # The raw exception is raised by the method itself, but wrapped by _initialize
            with pytest.raises(InvalidGitRepositoryError, match="Invalid git repository"):
                bundle._clone_bare_repo_if_required()

            # Verify cleanup was called twice (once for each failed attempt)
            assert mock_shutil.rmtree.call_count == 2
            mock_shutil.rmtree.assert_called_with(bundle.bare_repo_path)

            # Verify Repo was called twice (failed attempt + failed retry)
            assert mock_repo_class.call_count == 2

    @pytest.mark.parametrize(
        ("github_app_auth", "expected_attempts"),
        [
            pytest.param(True, 5, id="github-app-token-backs-off"),
            pytest.param(False, 2, id="other-auth-fails-fast"),
        ],
    )
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_clone_bare_repo_retry_policy_depends_on_auth(
        self, mock_githook, github_app_auth, expected_attempts
    ):
        """GitHub rejects a just-issued App installation token with "Repository not found" for a few
        seconds, so only a GitHub App connection gets extra attempts with a wait in between. Every other
        connection keeps failing fast: a repository it cannot clone now will not appear a few seconds later."""
        mock_githook.return_value.repo_url = AIRFLOW_HTTPS_URL
        mock_githook.return_value.env = {}
        mock_githook.return_value.uses_github_app_auth = github_app_auth
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)

        sleeps = []
        with (
            mock.patch(
                "airflow.providers.git.bundles.git.Repo.clone_from",
                autospec=True,
                side_effect=GitCommandError(["git", "clone"], 128, stderr="remote: Repository not found."),
            ) as mock_clone,
            mock.patch.object(GitDagBundle._clone_bare_repo_if_required.retry, "sleep", sleeps.append),
            pytest.raises(GitCommandError),
        ):
            bundle._clone_bare_repo_if_required()

        assert mock_clone.call_count == expected_attempts
        if github_app_auth:
            assert all(s > 0 for s in sleeps), "each retry must wait for the token to become usable"
        else:
            assert not any(sleeps), "no wait for connections the token window cannot affect"

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_survives_upstream_tag_deletion(self, mock_githook, git_repo):
        """Refresh succeeds when tracked tag is deleted upstream; local copy persists."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        initial_commit = repo.head.commit

        repo.create_tag("ephemeral")
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="ephemeral")
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == initial_commit.hexsha

        # Delete the tag from the upstream repo
        repo.delete_tag("ephemeral")

        # Refresh still succeeds because git fetch refspecs don't prune deleted tags
        bundle.refresh()
        assert _version_str(bundle.get_current_version()) == initial_commit.hexsha

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert {"test_dag.py"} == files_in_repo

    @pytest.mark.parametrize(
        "fetch_method",
        ["airflow.providers.git.bundles.git.GitDagBundle._fetch_bare_repo", "git.remote.Remote.fetch"],
    )
    @pytest.mark.parametrize("expose_refresh_contract", [True, False])
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_failure_preserves_previous_checkout(
        self, mock_githook, git_repo, fetch_method, expose_refresh_contract, monkeypatch
    ):
        """A failed refresh must not corrupt the previous working tree."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        bundle.initialize()

        files_before = {f.name for f in bundle.path.iterdir() if f.is_file()}
        version_before = bundle.get_current_version()

        # Add a new commit upstream
        new_file = repo_path / "new_file.py"
        new_file.write_text("new content")
        repo.index.add([new_file])
        repo.index.commit("New commit")

        fetch_error = GitCommandError("fetch", "simulated")

        def fail_fetch(remote, *args, **kwargs):
            if fetch_method.endswith("Remote.fetch") and remote.repo.bare:
                return []
            raise fetch_error

        supports_contract = DagBundleRefreshError is not None and expose_refresh_contract
        if not expose_refresh_contract:
            monkeypatch.delattr(bundle_base, "DagBundleRefreshError", raising=False)
        with mock.patch(fetch_method, autospec=True, side_effect=fail_fetch):
            with pytest.raises(DagBundleRefreshError if supports_contract else GitCommandError) as exc_info:
                bundle.refresh()

        if supports_contract:
            assert exc_info.value.source_unchanged is True
            assert exc_info.value.__cause__ is fetch_error
        else:
            assert exc_info.value is fetch_error
        # Working tree should be unchanged from before the failed refresh
        files_after = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert files_before == files_after
        assert bundle.get_current_version() == version_before

    @pytest.mark.parametrize("failure_stage", ["configure", "enter"])
    @pytest.mark.parametrize("expose_refresh_contract", [True, False])
    @mock.patch.object(GitDagBundle, "_fetch_bare_repo", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_credential_failure_preserves_source(
        self, mock_githook, mock_fetch, failure_stage, expose_refresh_contract, monkeypatch
    ):
        mock_githook.return_value.repo_url = AIRFLOW_HTTPS_URL
        mock_githook.return_value.env = {}
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        bundle.repo = mock.MagicMock(spec=Repo)
        error = RuntimeError("Unable to acquire GitHub App credentials")
        configure = bundle.hook.configure_hook_env
        if failure_stage == "configure":
            configure.side_effect = error
        else:
            configure.return_value.__enter__.side_effect = error

        supports_contract = DagBundleRefreshError is not None and expose_refresh_contract
        if not expose_refresh_contract:
            monkeypatch.delattr(bundle_base, "DagBundleRefreshError", raising=False)

        with pytest.raises(DagBundleRefreshError if supports_contract else RuntimeError) as exc_info:
            bundle.refresh()

        if supports_contract:
            assert exc_info.value.source_unchanged is True
            assert exc_info.value.__cause__ is error
        else:
            assert exc_info.value is error
        mock_fetch.assert_not_called()
        bundle.repo.remotes.origin.fetch.assert_not_called()
        bundle.repo.head.reset.assert_not_called()

    @pytest.mark.parametrize("fetch_stage", ["bare", "working_tree"])
    @mock.patch.object(GitDagBundle, "_fetch_bare_repo", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_unexpected_fetch_failure_propagates(self, mock_githook, mock_fetch, fetch_stage):
        mock_githook.return_value.repo_url = AIRFLOW_HTTPS_URL
        mock_githook.return_value.env = {}
        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        bundle.repo = mock.MagicMock(spec=Repo)
        error = RuntimeError("Unexpected fetch failure")
        fetch = mock_fetch if fetch_stage == "bare" else bundle.repo.remotes.origin.fetch
        fetch.side_effect = error

        with pytest.raises(RuntimeError) as exc_info:
            bundle.refresh()

        assert exc_info.value is error
        bundle.repo.head.reset.assert_not_called()

    @pytest.mark.parametrize(
        "mutation_method",
        ["git.refs.head.HEAD.reset", "airflow.providers.git.bundles.git.GitDagBundle._fetch_submodules"],
    )
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_failure_does_not_guarantee_unchanged_source_after_mutation(
        self, mock_githook, git_repo, mutation_method
    ):
        repo_path, _ = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        bundle = GitDagBundle(name="test", tracking_ref=GIT_DEFAULT_BRANCH)
        bundle.initialize()
        bundle.submodules = True
        version_before = bundle.get_current_version()
        error = GitCommandError("reset or submodule update", "simulated partial failure")

        def mutate_then_fail(*args, **kwargs):
            (bundle.path / "test_dag.py").write_text("partially changed content")
            raise error

        with mock.patch(mutation_method, autospec=True, side_effect=mutate_then_fail):
            with pytest.raises((GitCommandError, RuntimeError)) as exc_info:
                bundle.refresh()

        assert bundle.get_current_version() == version_before
        assert (bundle.path / "test_dag.py").read_text() == "partially changed content"
        if DagBundleRefreshError is not None:
            assert not isinstance(exc_info.value, DagBundleRefreshError)
        assert exc_info.value is error or exc_info.value.__cause__ is error

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_versioned_bundle_raises(self, mock_githook, git_repo):
        """Calling refresh() on a versioned bundle must raise AirflowException."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        version = repo.head.commit.hexsha

        bundle = GitDagBundle(
            name="test",
            git_conn_id=CONN_HTTPS,
            version=version,
            tracking_ref=GIT_DEFAULT_BRANCH,
            prune_dotgit_folder=False,
        )
        bundle.initialize()

        with pytest.raises(AirflowException, match="Refreshing a specific version is not supported"):
            bundle.refresh()

        assert_repo_is_closed(bundle)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.shutil", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.os.path.exists", autospec=True)
    def test_clone_repo_invalid_repository_error_retry(self, mock_exists, mock_shutil, mock_githook):
        """Test that InvalidGitRepositoryError on working repo triggers cleanup and retry."""
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}

        mock_exists.return_value = True

        with mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True) as mock_repo_class:
            # First call to Repo() raises InvalidGitRepositoryError, second succeeds
            mock_repo_class.side_effect = [
                InvalidGitRepositoryError("Invalid git repository"),
                mock.MagicMock(spec=Repo),  # Second attempt succeeds
            ]
            mock_repo_class.clone_from.return_value = mock_repo_class.return_value

            bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="main")
            bundle.bare_repo_path = "/fake/bare"

            bundle._clone_repo_if_required()

            # Verify cleanup was called for the working repo path
            mock_shutil.rmtree.assert_called_once_with(bundle.repo_path)

            # Verify Repo was called twice (failed attempt + retry)
            assert mock_repo_class.call_count == 2

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_interrupted_clone_leaves_no_working_repo(self, mock_githook, git_repo):
        """A clone killed part way through must not leave a repository behind at repo_path."""
        repo_path, _ = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        # Get the bare mirror in place so only the working clone is interrupted below.
        bundle.initialize()
        shutil.rmtree(bundle.repo_path)

        def clone_then_get_killed(*_, to_path=None, **__):
            # git clone writes the .git skeleton before it writes refs or the working tree, so a
            # process killed in that window leaves a directory git can open but cannot check out.
            dot_git = Path(to_path) / ".git"
            dot_git.mkdir(parents=True)
            (dot_git / "HEAD").write_text(f"ref: refs/heads/{GIT_DEFAULT_BRANCH}\n")
            raise KeyboardInterrupt("killed mid-clone")

        with mock.patch(
            "airflow.providers.git.bundles.git.Repo.clone_from",
            autospec=True,
            side_effect=clone_then_get_killed,
        ):
            with pytest.raises(KeyboardInterrupt):
                bundle._clone_repo_if_required()

        assert not bundle.repo_path.exists()
        assert not bundle._staging_repo_path.exists()

        # The next initialization clones again instead of reusing a repository that can never
        # check out the tracking ref.
        bundle.initialize()
        assert {f.name for f in bundle.path.iterdir() if f.is_file()} == {"test_dag.py"}
        assert_repo_is_closed(bundle)

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_stale_staging_directory_is_discarded(self, mock_githook, git_repo):
        """A staging directory left behind by a killed clone is cleared before the next clone starts."""
        repo_path, _ = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH)
        # Get the bare mirror in place, then recreate what a SIGKILL part way through a clone leaves.
        bundle.initialize()
        shutil.rmtree(bundle.repo_path)
        staging_path = bundle._staging_repo_path
        (staging_path / ".git").mkdir(parents=True)

        # Called directly: the retry on _clone_repo_if_required would otherwise hide a failed first
        # clone into the non-empty staging directory.
        bundle._clone_working_repo()

        assert not staging_path.exists()
        assert {f.name for f in bundle.repo_path.iterdir() if f.is_file()} == {"test_dag.py"}

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_staging_directory_left_by_one_version_is_discarded_by_another(self, mock_githook, git_repo):
        """A version that is never cloned again must not keep the staging directory of its killed clone."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        first_commit = repo.head.commit.hexsha
        second_file = repo_path / "second_dag.py"
        second_file.write_text("second")
        repo.index.add([second_file])
        second_commit = repo.index.commit("Second commit").hexsha

        killed = GitDagBundle(
            name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH, version=first_commit
        )
        # Get the bare mirror in place, then recreate what a SIGKILL part way through cloning
        # first_commit leaves: its finally never runs, so the staging directory stays.
        killed.initialize()
        shutil.rmtree(killed.repo_path)
        (killed._staging_repo_path / ".git").mkdir(parents=True)

        bundle = GitDagBundle(
            name="test", git_conn_id=CONN_HTTPS, tracking_ref=GIT_DEFAULT_BRANCH, version=second_commit
        )
        bundle.initialize()

        assert not killed._staging_repo_path.exists()
        assert not [p for p in bundle.base_dir.iterdir() if p.name.startswith(".staging")]
        assert {f.name for f in bundle.path.iterdir() if f.is_file()} == {"test_dag.py", "second_dag.py"}

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_interrupted_checkout_of_tracking_ref_leaves_no_working_repo(self, mock_githook, git_repo):
        """Checking out a tracking ref that is not the default branch must also finish before the rename."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}
        repo.git.checkout("-b", "release")
        release_file = repo_path / "release_dag.py"
        release_file.write_text("release only")
        repo.index.add([release_file])
        repo.index.commit("Release commit")
        repo.git.checkout(GIT_DEFAULT_BRANCH)

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="release")

        def checkout_then_get_killed(git_cmd, *args, **kwargs):
            # git writes the target's files before it updates the index, so a process killed in
            # that window leaves files the index does not know about, and every later checkout
            # refuses to overwrite them.
            (Path(git_cmd._working_dir) / "release_dag.py").write_text("partial")
            raise KeyboardInterrupt("killed mid-checkout")

        with mock.patch.object(GitCmd, "checkout", checkout_then_get_killed, create=True):
            with pytest.raises(KeyboardInterrupt):
                bundle.initialize()

        assert not bundle.repo_path.exists()
        assert not bundle._staging_repo_path.exists()

        bundle.initialize()
        assert {f.name for f in bundle.path.iterdir() if f.is_file()} == {"test_dag.py", "release_dag.py"}
        assert_repo_is_closed(bundle)

    @mock.patch("airflow.providers.git.bundles.git.shutil", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.os.path.exists", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_initialize_fetches_submodules_when_enabled(
        self, mock_repo_class, mock_githook, mock_exists, mock_shutil
    ):
        """Test that submodules are synced and updated when submodules=True during initialization."""
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}

        # Mock exists to return True so we skip the clone logic and go straight to initialization
        mock_exists.return_value = True

        mock_repo_instance = mock_repo_class.return_value
        # Ensure _has_version returns True so we don't try to fetch origin
        mock_repo_instance.commit.return_value = mock.MagicMock(spec=Commit)

        bundle = GitDagBundle(
            name="test",
            git_conn_id="git_default",
            tracking_ref="main",
            version="123456",
            submodules=True,
        )

        bundle.initialize()

        # Verify submodule commands were called
        mock_repo_instance.git.submodule.assert_has_calls(
            [mock.call("sync", "--recursive"), mock.call("update", "--init", "--recursive", "--jobs", "1")]
        )
        mock_shutil.rmtree.assert_not_called()

    @mock.patch("airflow.providers.git.bundles.git.shutil", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.os.path.exists", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_refresh_fetches_submodules_when_enabled(
        self, mock_repo_class, mock_githook, mock_exists, mock_shutil
    ):
        """Test that submodules are synced and updated when submodules=True during refresh."""
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}
        mock_exists.return_value = True

        mock_repo_instance = mock_repo_class.return_value

        bundle = GitDagBundle(
            name="test",
            git_conn_id="git_default",
            tracking_ref="main",
            submodules=True,
        )

        # Calling initialize without a specific version triggers refresh()
        bundle.initialize()

        # Verify submodule commands were called
        mock_repo_instance.git.submodule.assert_has_calls(
            [mock.call("sync", "--recursive"), mock.call("update", "--init", "--recursive", "--jobs", "1")]
        )
        mock_shutil.rmtree.assert_not_called()

    @mock.patch("airflow.providers.git.bundles.git.shutil", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.os.path.exists", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_submodules_disabled_by_default(self, mock_repo_class, mock_githook, mock_exists, mock_shutil):
        """Test that submodules are NOT fetched by default."""
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}
        mock_exists.return_value = True

        mock_repo_instance = mock_repo_class.return_value

        bundle = GitDagBundle(
            name="test",
            git_conn_id="git_default",
            tracking_ref="main",
            version="123456",
            # submodules defaults to False
        )

        bundle.initialize()

        # Ensure submodule commands were NOT called
        mock_repo_instance.git.submodule.assert_not_called()

    @mock.patch("airflow.providers.git.bundles.git.shutil", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.os.path.exists", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_submodule_fetch_error_raises_runtime_error(
        self, mock_repo_class, mock_githook, mock_exists, mock_shutil
    ):
        """Test that a GitCommandError during submodule update is raised as a RuntimeError."""
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {}
        mock_exists.return_value = True

        mock_repo_instance = mock_repo_class.return_value
        mock_repo_instance.commit.return_value = mock.MagicMock(spec=Commit)

        # Simulate a git error when running submodule update
        mock_repo_instance.git.submodule.side_effect = GitCommandError("submodule update", "failed")

        bundle = GitDagBundle(
            name="test",
            git_conn_id="git_default",
            tracking_ref="main",
            version="123456",
            submodules=True,
        )

        with pytest.raises(RuntimeError, match="Error pulling submodule from repository"):
            bundle.initialize()

        mock_shutil.rmtree.assert_not_called()

    @patch.dict(
        os.environ,
        {
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": "protocol.file.allow",
            "GIT_CONFIG_VALUE_0": "always",
        },
    )
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_with_real_submodules_after_ref_change(self, mock_githook, tmp_path_factory):
        """Refresh with real submodules works when the main repo changes but submodule ref stays the same."""
        # Create submodule repo
        sub_dir = tmp_path_factory.mktemp("subrepo")
        sub_repo = Repo.init(sub_dir)
        sub_repo.git.symbolic_ref("HEAD", f"refs/heads/{GIT_DEFAULT_BRANCH}")
        sub_file = sub_dir / "sub_file.py"
        sub_file.write_text("sub content")
        sub_repo.index.add([sub_file])
        sub_repo.index.commit("Sub initial commit")

        # Create main repo with submodule
        main_dir = tmp_path_factory.mktemp("mainrepo")
        main_repo = Repo.init(main_dir)
        main_repo.git.symbolic_ref("HEAD", f"refs/heads/{GIT_DEFAULT_BRANCH}")
        main_file = main_dir / "main_file.py"
        main_file.write_text("main content")
        main_repo.index.add([main_file])
        main_repo.index.commit("Main initial commit")

        # Add submodule
        main_repo.git.submodule("add", str(sub_dir), "mysub")
        main_repo.index.commit("Add submodule")
        initial_commit = main_repo.head.commit
        main_repo.create_tag("v1")

        mock_githook.return_value.repo_url = str(main_dir)
        mock_githook.return_value.env = {}
        bundle = GitDagBundle(
            name="test_submod",
            git_conn_id=CONN_HTTPS,
            tracking_ref="v1",
            submodules=True,
        )
        bundle.initialize()
        assert _version_str(bundle.get_current_version()) == initial_commit.hexsha

        # Verify submodule content is checked out
        sub_content = (bundle.repo_path / "mysub" / "sub_file.py").read_text()
        assert sub_content == "sub content"

        # Add a new file to main repo (submodule ref unchanged) and move the tag
        new_main_file = main_dir / "extra.py"
        new_main_file.write_text("extra content")
        main_repo.index.add([new_main_file])
        new_commit = main_repo.index.commit("Extra file")
        main_repo.create_tag("v1", force=True)

        bundle.refresh()

        assert _version_str(bundle.get_current_version()) == new_commit.hexsha
        files_in_repo = {f.name for f in bundle.repo_path.iterdir() if f.is_file()}
        assert "extra.py" in files_in_repo

        # Submodule content remains intact
        sub_content = (bundle.repo_path / "mysub" / "sub_file.py").read_text()
        assert sub_content == "sub content"

    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    def test_refresh_ambiguous_ref_prefers_branch_over_tag(self, mock_githook, git_repo):
        """When tracking_ref matches both a branch and tag, refresh follows the branch."""
        repo_path, repo = git_repo
        mock_githook.return_value.repo_url = repo_path
        mock_githook.return_value.env = {}

        # Create a branch named "ambiguous" at the initial commit
        repo.create_head("ambiguous")

        # Create a new commit and point a tag named "ambiguous" at it
        tag_file = repo_path / "tag_file.py"
        tag_file.write_text("tag content")
        repo.index.add([tag_file])
        repo.index.commit("Tag commit")
        repo.create_tag("ambiguous")

        # Move the "ambiguous" branch to another new commit
        repo.heads.ambiguous.checkout()
        branch_file = repo_path / "branch_file.py"
        branch_file.write_text("branch content")
        repo.index.add([branch_file])
        branch_commit = repo.index.commit("Branch commit")

        # Switch back to main so the upstream repo has a clean HEAD
        repo.heads[GIT_DEFAULT_BRANCH].checkout()

        bundle = GitDagBundle(name="test", git_conn_id=CONN_HTTPS, tracking_ref="ambiguous")
        bundle.initialize()

        # refresh() prefers origin/ambiguous (branch) over the ambiguous tag
        bundle.refresh()
        assert _version_str(bundle.get_current_version()) == branch_commit.hexsha

        files_in_repo = {f.name for f in bundle.path.iterdir() if f.is_file()}
        assert "branch_file.py" in files_in_repo

    @mock.patch("airflow.providers.git.bundles.git.shutil", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.os.path.exists", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_fetch_submodules_applies_ssh_env_during_initialize(
        self, mock_repo_class, mock_githook, mock_exists, mock_shutil
    ):
        """Test that git submodule command runs in custom_environment(GIT_SSH_COMMAND=...)."""
        SSH_CMD = "ssh -i /id_rsa -o StrictHostKeyChecking=no"
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {"GIT_SSH_COMMAND": SSH_CMD}
        mock_exists.return_value = True  # Skips clone

        mock_submodules_repo_instance = mock.MagicMock(spec=Repo)
        mock_repo_class.side_effect = [mock.MagicMock(spec=Repo), mock_submodules_repo_instance]
        mock_submodules_repo_instance.commit.return_value = mock.MagicMock(spec=Commit)

        bundle = GitDagBundle(
            name="test",
            git_conn_id="git_default",
            tracking_ref="main",
            version="123456",
            submodules=True,
        )
        bundle.initialize()

        mock_submodules_repo_instance.git.custom_environment.assert_called_once_with(GIT_SSH_COMMAND=SSH_CMD)
        mock_shutil.rmtree.assert_not_called()

    @mock.patch("airflow.providers.git.bundles.git.shutil", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.os.path.exists", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.GitHook", autospec=True)
    @mock.patch("airflow.providers.git.bundles.git.Repo", autospec=True)
    def test_fetch_submodules_applies_ssh_env_during_refresh(
        self, mock_repo_class, mock_githook, mock_exists, mock_shutil
    ):
        """Test that submodule sync/update run inside custom_environment(GIT_SSH_COMMAND=...) during refresh."""
        SSH_CMD = "ssh -i /id_rsa -o StrictHostKeyChecking=no"
        mock_githook.return_value.repo_url = "git@github.com:apache/airflow.git"
        mock_githook.return_value.env = {"GIT_SSH_COMMAND": SSH_CMD}
        mock_exists.return_value = True

        mock_working_repo = mock.MagicMock(spec=Repo)
        mock_repo_class.side_effect = [mock.MagicMock(spec=Repo), mock_working_repo]

        bundle = GitDagBundle(
            name="test",
            git_conn_id="git_default",
            tracking_ref="main",
            submodules=True,
        )

        # Calling initialize without a specific version triggers refresh()
        bundle.initialize()

        mock_working_repo.git.custom_environment.assert_called_once_with(GIT_SSH_COMMAND=SSH_CMD)
        mock_shutil.rmtree.assert_not_called()

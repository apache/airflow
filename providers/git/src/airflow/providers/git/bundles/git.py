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
import shutil
import time
from contextlib import ExitStack, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

import structlog
from git import Repo
from git.exc import BadName, GitCommandError, InvalidGitRepositoryError, NoSuchPathError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from airflow.dag_processing.bundles import base as bundle_base
from airflow.providers.common.compat.bundles import BaseDagBundle
from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.common.compat.version_compat import AIRFLOW_V_3_3_PLUS
from airflow.providers.git.hooks.git import GitHook

if AIRFLOW_V_3_3_PLUS:
    from airflow.dag_processing.bundles.base import BundleVersion

if TYPE_CHECKING:
    from tenacity import RetryCallState

# GitHub rejects a just-issued App installation token with "Repository not found" for a few seconds,
# and a fresh GitHook mints one right before the bare clone. Only that auth path gets extra attempts
# with a wait in between (2, 4, 8, 15 s); every other one keeps two immediate attempts, so a repository
# that can never be cloned still fails fast.
_CLONE_STOP = stop_after_attempt(2)
_GITHUB_APP_CLONE_STOP = stop_after_attempt(5)
_GITHUB_APP_CLONE_WAIT = wait_exponential(multiplier=2, max=15)

# Must exceed the longest expected reset, since a git process that is still running may own the lock.
_STALE_INDEX_LOCK_SECONDS = 600


def _bare_clone_stop(retry_state: RetryCallState) -> bool:
    bundle: GitDagBundle = retry_state.args[0]
    stop = _GITHUB_APP_CLONE_STOP if bundle._uses_github_app_auth() else _CLONE_STOP
    return stop(retry_state)


def _bare_clone_wait(retry_state: RetryCallState) -> float:
    bundle: GitDagBundle = retry_state.args[0]
    return _GITHUB_APP_CLONE_WAIT(retry_state) if bundle._uses_github_app_auth() else 0


class GitDagBundle(BaseDagBundle):
    """
    git DAG bundle - exposes a git repository as a DAG bundle.

    Instead of cloning the repository every time, we clone the repository once into a bare repo from the source
    and then do a clone for each version from there.

    :param tracking_ref: Branch, tag, or commit SHA for this DAG bundle
    :param subdir: Subdirectory within the repository where the DAGs are stored (Optional)
    :param git_conn_id: Connection ID for SSH/token based connection to the repository (Optional)
    :param repo_url: Explicit Git repository URL to override the connection's host. (Optional)
    :param submodules: Whether to initialize git submodules. In case of submodules, the .git folder is preserved.
    :param prune_dotgit_folder: Remove .git folder from the versions after cloning.

        The per-version clone is not a full "git" copy (it makes use of git's `--local` ability
        to share the object directory via hard links, but if you have a lot of current versions
        running, or an especially large git repo leaving this as True will save some disk space
        at the expense of `git` operations not working in the bundle that Tasks run from.
    :param sparse_dirs: List of directories to include when cloning the repository. Needs git version 2.25 or higher.

        The sparse checkout will only produce the files and subfolders of the list of provided directories
        into the working tree. The "cone" mode is used, which means that effective and fast filtering can be made.
        See https://git-scm.com/docs/git-sparse-checkout for more information on the sparse checkout feature.
    """

    supports_versioning = True

    def __init__(
        self,
        *,
        tracking_ref: str,
        subdir: str | None = None,
        git_conn_id: str | None = None,
        repo_url: str | None = None,
        submodules: bool = False,
        prune_dotgit_folder: bool = True,
        sparse_dirs: list[str] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.tracking_ref = tracking_ref
        self.subdir = subdir
        self.bare_repo_path = self.base_dir / "bare"
        if self.version:
            self.repo_path = self.versions_dir / self.version
        else:
            self.repo_path = self.base_dir / "tracking_repo"
        self.git_conn_id = git_conn_id
        self.repo_url = repo_url
        self.submodules = submodules
        self.sparse_dirs = sparse_dirs
        # Force prune to False if submodules are used, otherwise git links break
        if self.submodules:
            self.prune_dotgit_folder = False
        else:
            self.prune_dotgit_folder = prune_dotgit_folder

        # A subclass may extend _get_log_context() with attributes it sets after this constructor returns,
        # so the constructor binds only this class's context and leaves self._log to be built after it.
        log = structlog.get_logger(__name__).bind(
            bundle_name=self.name, version=self.version, **GitDagBundle._get_log_context(self)
        )
        log.debug("bundle configured")
        self.hook: GitHook | None = None
        try:
            self.hook = GitHook(git_conn_id=git_conn_id or "git_default", repo_url=self.repo_url)
        except Exception as e:
            if not self.repo_url:
                # when repo_url is not provided, we need the connection to get it and if we fail here, we raise
                raise
            # if repo_url is provided, connection can be optional for auth, so we log and continue to enable
            # public repos to work without connection
            log.info(
                "Connection not found but repo_url provided, continuing without Airflow connection",
                git_conn_id=git_conn_id,
                exc_info=str(e),
            )

        if self.hook and self.hook.repo_url:
            self.repo_url = self.hook.repo_url
            log.debug("repo_url updated from hook")

    def _is_pruned_worktree(self) -> bool:
        # True if version path exists and has no .git
        if not self.version:
            return False
        if not self.repo_path.exists() or not self.repo_path.is_dir():
            return False
        return not (self.repo_path / ".git").exists()

    def _local_repo_has_version(self) -> bool:
        """Check if the local repo already has the correct version checked out."""
        if not self.version or not self.repo_path.is_dir() or not (self.repo_path / ".git").exists():
            return False
        repo = None
        try:
            repo = Repo(self.repo_path)
            expected_commit = repo.commit(self.version)
            has_version = repo.head.commit.hexsha == expected_commit.hexsha
            return has_version
        except (InvalidGitRepositoryError, NoSuchPathError, BadName, GitCommandError, ValueError):
            return False
        finally:
            if repo is not None:
                repo.close()

    def _discard_working_tree_changes(self, repo: Repo) -> None:
        """
        Reset a reused versioned clone to its HEAD.

        A process killed during an earlier reset leaves ``.git/index.lock`` behind, and git then refuses
        every later reset, so all tasks pinned to this version fail until the storage is cleared by hand.
        Holding ``lock()`` does not prove the file is stale: when only the Python process is killed, its
        git child keeps running after ``lock()`` is released. So only an old file is removed, and a recent
        one makes the reset fail as git intends.
        """
        index_lock = Path(repo.git_dir) / "index.lock"
        try:
            lock_age = time.time() - index_lock.stat().st_mtime
        except FileNotFoundError:
            lock_age = 0
        if lock_age > _STALE_INDEX_LOCK_SECONDS:
            self._log.warning("Removing index.lock left by an interrupted git process", path=index_lock)
            index_lock.unlink(missing_ok=True)
        # Discard any working-tree mutations a previous task left behind
        # so the bundle is the clean state callers expect.
        repo.git.reset("--hard", "HEAD")
        repo.git.clean("-fd")

    def _get_log_context(self) -> dict[str, Any]:
        return {
            "bare_repo_path": self.bare_repo_path,
            "repo_path": self.repo_path,
            "versions_path": self.versions_dir,
            "git_conn_id": self.git_conn_id,
            "submodules": self.submodules,
            "sparse_dirs": self.sparse_dirs,
        }

    def _initialize(self):
        with self.lock():
            # Avoids re-cloning on every task run when:
            # 1. A versioned worktree already exists on disk without a .git directory
            # 2. The local repo already has the expected version
            if self._is_pruned_worktree():
                self._log.debug(
                    "Using existing pruned worktree",
                    repo_path=self.repo_path,
                    version=self.version,
                )
                self._sync_bare_repo_remote_url()
                return
            if self._local_repo_has_version():
                self._log.debug(
                    "Using existing local repo with correct version",
                    repo_path=self.repo_path,
                    version=self.version,
                )
                try:
                    repo = Repo(self.repo_path)
                except (InvalidGitRepositoryError, NoSuchPathError, GitCommandError) as e:
                    self._log.debug(
                        "Falling back to clone path after failing to reopen local repo",
                        repo_path=self.repo_path,
                        version=self.version,
                        exc=e,
                    )
                else:
                    try:
                        self._discard_working_tree_changes(repo)
                        if self.submodules:
                            # The process that made this clone may have died before fetching them.
                            self.repo = repo
                            self._initialize_submodules()
                    finally:
                        repo.close()
                    if self.prune_dotgit_folder:
                        shutil.rmtree(self.repo_path / ".git")
                        self.repo = None
                    else:
                        # Assign self.repo so get_current_version() returns the resolved
                        # HEAD hexsha rather than the raw self.version (which may be a
                        # tag or short SHA).
                        self.repo = repo
                    self._sync_bare_repo_remote_url()
                    return

            cm = self.hook.configure_hook_env() if self.hook else nullcontext()
            with cm:
                try:
                    self._clone_bare_repo_if_required()
                except GitCommandError as e:
                    raise RuntimeError("Error cloning repository") from e
                except InvalidGitRepositoryError as e:
                    raise RuntimeError(f"Invalid git repository at {self.bare_repo_path}") from e
                self._ensure_version_in_bare_repo()
            self.bare_repo.close()

            try:
                self._clone_repo_if_required()
            except GitCommandError as e:
                raise RuntimeError("Error cloning repository") from e
            except InvalidGitRepositoryError as e:
                raise RuntimeError(f"Invalid git repository at {self.repo_path}") from e
            # A fresh clone is already on tracking_ref, so this only moves a reused repo_path.
            # If tracking_ref was just repointed to a SHA that predates this working clone's
            # last fetch, this checkout fails until the clone is fetched or storage is cleared;
            # tracked at https://github.com/apache/airflow/issues/71388
            self.repo.git.checkout(self.tracking_ref)
            self._log.debug("bundle initialize", version=self.version)
            if self.version:
                if not self._has_version(self.repo, self.version):
                    self.repo.remotes.origin.fetch()
                self.repo.head.set_reference(str(self.repo.commit(self.version)))
                self.repo.head.reset(index=True, working_tree=True)

                if self.submodules:
                    self._initialize_submodules()

                if self.prune_dotgit_folder:
                    self.repo.close()
                    shutil.rmtree(self.repo_path / ".git")
                    self.repo = None
            else:
                self.refresh()

            if self.repo is not None:
                self.repo.close()

    def initialize(self) -> None:
        if not self.repo_url:
            raise AirflowException(f"Connection {self.git_conn_id} doesn't have a host url")
        self._initialize()
        super().initialize()

    @retry(
        retry=retry_if_exception_type((InvalidGitRepositoryError, GitCommandError)),
        stop=stop_after_attempt(2),
        reraise=True,
    )
    def _clone_repo_if_required(self) -> None:
        try:
            if not os.path.exists(self.repo_path):
                self._log.info(
                    "Cloning repository", repo_path=self.repo_path, bare_repo_path=self.bare_repo_path
                )
                self._clone_working_repo()
            else:
                self._log.debug("repo exists", repo_path=self.repo_path)
            self.repo = Repo(self.repo_path)
        except NoSuchPathError as e:
            # Protection should the bare repo be removed manually
            raise FileNotFoundError(f"Repository path: {self.bare_repo_path} not found") from e
        except (InvalidGitRepositoryError, GitCommandError) as e:
            self._log.warning(
                "Repository clone/open failed, cleaning up and retrying",
                repo_path=self.repo_path,
                exc=e,
            )
            if os.path.exists(self.repo_path):
                shutil.rmtree(self.repo_path)
            raise

    def _uses_github_app_auth(self) -> bool:
        return self.hook is not None and self.hook.uses_github_app_auth

    @property
    def _staging_repo_path(self) -> Path:
        """
        Where a working clone is assembled before it is moved onto ``repo_path``.

        One path serves the tracking repo and every version. A killed clone skips its own cleanup,
        so the next clone of any version has to find what it left. Sharing the path is safe because
        every clone runs under ``lock()``, which is taken per bundle name.
        """
        return self.base_dir / ".staging"

    def _clone_working_repo(self) -> None:
        """
        Assemble the working clone in a staging directory and move it onto ``repo_path``.

        ``Repo.clone_from`` writes into its target as it goes, so a process killed part way
        through a clone leaves behind a directory that git can open but that cannot check out
        the tracking ref, and nothing removes it. Cloning into a sibling directory and renaming
        it means an interrupted clone never leaves a half-written ``repo_path``, so the next
        initialization clones again rather than reusing a repository that can never recover.
        The tracking ref is checked out here too, before the rename, because an interrupted
        checkout leaves the same unrecoverable state as an interrupted clone.
        """
        staging_path = self._staging_repo_path
        # Left behind by an attempt that did not survive long enough to clean up after itself.
        if os.path.exists(staging_path):
            self._log.info("Discarding staging directory from an earlier clone", path=staging_path)
            shutil.rmtree(staging_path)
        try:
            Repo.clone_from(
                url=self.bare_repo_path,
                to_path=staging_path,
                multi_options=["--sparse", "--no-checkout"] if self.sparse_dirs else ["--no-checkout"],
            )
            repo = Repo(staging_path)
            try:
                if self.sparse_dirs:
                    self._log.info("Setting up sparse checkout")
                    repo.git.sparse_checkout("init", "--cone")
                    repo.git.sparse_checkout("set", *self.sparse_dirs)
                repo.git.checkout(self.tracking_ref)
            finally:
                # The rename below moves this repository's working directory, so let go of
                # the git processes it is holding open first.
                repo.close()
            # git clone used to create this for us when it wrote straight into repo_path.
            self.repo_path.parent.mkdir(parents=True, exist_ok=True)
            os.replace(staging_path, self.repo_path)
        finally:
            if os.path.exists(staging_path):
                shutil.rmtree(staging_path, ignore_errors=True)

    @retry(
        retry=retry_if_exception_type((InvalidGitRepositoryError, GitCommandError)),
        stop=_bare_clone_stop,
        wait=_bare_clone_wait,
        reraise=True,
    )
    def _clone_bare_repo_if_required(self) -> None:
        if not self.repo_url:
            raise AirflowException(f"Connection {self.git_conn_id} doesn't have a host url")

        try:
            if not os.path.exists(self.bare_repo_path):
                self._log.info("Cloning bare repository", bare_repo_path=self.bare_repo_path)
                Repo.clone_from(
                    url=self.repo_url,
                    to_path=self.bare_repo_path,
                    bare=True,
                    env=self.hook.env if self.hook else None,
                )
            self.bare_repo = Repo(self.bare_repo_path)
            # Not the best-effort wrapper: a GitCommandError from the rewrite must reach the
            # handler below, which drops the bare repo and re-clones it credential-free.
            self._rewrite_bare_repo_origin(self.bare_repo)

            # Fetch to ensure we have latest refs and validate repo integrity
            self._fetch_bare_repo()
        except (InvalidGitRepositoryError, GitCommandError) as e:
            self._log.warning(
                "Bare repository clone/open/fetch failed, cleaning up and retrying",
                bare_repo_path=self.bare_repo_path,
                exc=e,
            )
            if os.path.exists(self.bare_repo_path):
                shutil.rmtree(self.bare_repo_path)
            raise

    def _sync_bare_repo_remote_url(self) -> None:
        """
        Re-point the bare repo's origin at the current repo url.

        Called standalone from the ``_initialize`` fast paths that skip cloning and never
        reach ``_clone_bare_repo_if_required``, so a bundle that takes one would otherwise
        keep a credentialed origin url in ``bare/config`` forever. This is best-effort: a
        bundle that can still be served from disk must not fail to initialize because its
        bare repo is unreadable.
        """
        try:
            if not self.bare_repo_path.exists():
                return
            bare_repo = Repo(self.bare_repo_path)
            try:
                self._rewrite_bare_repo_origin(bare_repo)
            finally:
                bare_repo.close()
        except Exception as e:
            # Deliberately broad: opening the repo raises anything from ``configparser`` on a
            # truncated config to ``GitError`` on an unsafe remote url, and the fast paths this
            # runs ahead of never needed the bare repo at all.
            self._log.warning(
                "Could not rewrite the bare repository origin, a credential may remain in "
                "cleartext in the bundle's bare/config",
                bare_repo_path=self.bare_repo_path,
                exc=e,
            )

    @staticmethod
    def _carries_credentials(url: str) -> bool:
        """Report whether an origin url has ``user[:password]@`` in its authority."""
        if not url.startswith(("http://", "https://")):
            return False
        return "@" in url.partition("://")[2].partition("/")[0]

    def _rewrite_bare_repo_origin(self, bare_repo: Repo) -> None:
        if "origin" not in bare_repo.remotes:
            return
        origin = bare_repo.remotes.origin
        # Bundles cloned before credentials moved to a credential helper embedded ``user:token``
        # here, so the token sits in cleartext in ``<bundle>/bare/config`` where any Dag author
        # on the Dag processor can read it. Rewriting origin is what removes it from those
        # bundles. Only an origin holding one is rewritten: git resolves a local source to an
        # absolute path when it clones, and replacing that with a relative repo url would leave
        # an origin the bare repo cannot resolve.
        if self._carries_credentials(origin.url):
            self._log.info("Updating bare repository remote url", bare_repo_path=self.bare_repo_path)
            origin.set_url(str(self.repo_url))

    def _ensure_version_in_bare_repo(self) -> None:
        if not self.version:
            return
        if not self._has_version(self.bare_repo, self.version):
            self._fetch_bare_repo()
            if not self._has_version(self.bare_repo, self.version):
                raise AirflowException(f"Version {self.version} not found in the repository")

    def __repr__(self):
        return (
            f"<GitDagBundle("
            f"name={self.name!r}, "
            f"tracking_ref={self.tracking_ref!r}, "
            f"submodules={self.submodules!r}, "
            f"subdir={self.subdir!r}, "
            f"version={self.version!r}"
            f")>"
        )

    def get_current_version(self) -> str | BundleVersion:
        if self.version is not None and getattr(self, "repo", None) is None:
            hexsha = self.version
        else:
            with self.repo as repo:
                hexsha = repo.head.commit.hexsha
        if AIRFLOW_V_3_3_PLUS:
            return BundleVersion(version=hexsha)
        return hexsha

    @property
    def path(self) -> Path:
        if self.subdir:
            return self.repo_path / self.subdir
        return self.repo_path

    @staticmethod
    def _has_version(repo: Repo, version: str) -> bool:
        try:
            repo.commit(version)
            return True
        except (BadName, ValueError):
            return False

    def _fetch_bare_repo(self):
        refspecs = ["+refs/heads/*:refs/heads/*", "+refs/tags/*:refs/tags/*"]
        cm = nullcontext()
        if self.hook and (cmd := self.hook.env.get("GIT_SSH_COMMAND")):
            cm = self.bare_repo.git.custom_environment(GIT_SSH_COMMAND=cmd)
        with cm:
            self.bare_repo.remotes.origin.fetch(refspecs)
            self.bare_repo.close()

    @retry(
        retry=retry_if_exception_type((GitCommandError,)),
        stop=stop_after_attempt(2),
        reraise=True,
    )
    def _fetch_submodules(self) -> None:
        self._log.info("Initializing and updating submodules", repo_path=self.repo_path)
        cm = nullcontext()
        if self.hook and (cmd := self.hook.env.get("GIT_SSH_COMMAND")):
            cm = self.repo.git.custom_environment(GIT_SSH_COMMAND=cmd)
        with cm:
            self.repo.git.submodule("sync", "--recursive")
            self.repo.git.submodule("update", "--init", "--recursive", "--jobs", "1")

    def _initialize_submodules(self) -> None:
        cm = self.hook.configure_hook_env() if self.hook else nullcontext()
        with cm:
            try:
                self._fetch_submodules()
            except GitCommandError as e:
                raise RuntimeError("Error pulling submodule from repository") from e

    def refresh(self) -> None:
        if self.version:
            raise AirflowException("Refreshing a specific version is not supported")

        with self.lock(), ExitStack() as stack:
            # Older cores, including some reporting 3.4, lack this class, so probe rather than gate on version.
            refresh_error = getattr(bundle_base, "DagBundleRefreshError", None)
            try:
                if self.hook:
                    stack.enter_context(self.hook.configure_hook_env())
            except Exception as e:
                if refresh_error is not None:
                    raise refresh_error(
                        "Failed to prepare the Dag bundle; the previous source files are unchanged",
                        source_unchanged=True,
                    ) from e
                raise
            try:
                self._fetch_bare_repo()
                self.repo.remotes.origin.fetch(
                    ["+refs/heads/*:refs/remotes/origin/*", "+refs/tags/*:refs/tags/*"]
                )
            except GitCommandError as e:
                if refresh_error is not None:
                    raise refresh_error(
                        "Failed to fetch the Dag bundle; the previous source files are unchanged",
                        source_unchanged=True,
                    ) from e
                raise
            remote_branch = f"origin/{self.tracking_ref}"
            if remote_branch in [ref.name for ref in self.repo.remotes.origin.refs]:
                target = remote_branch
            else:
                target = self.tracking_ref
            self.repo.head.reset(target, index=True, working_tree=True)

            if self.submodules:
                try:
                    self._fetch_submodules()
                except GitCommandError as e:
                    raise RuntimeError("Error pulling submodule from repository") from e

            self.repo.close()

    @staticmethod
    def _convert_git_ssh_url_to_https(url: str) -> str:
        if not url.startswith("git@"):
            raise ValueError(f"Invalid git SSH URL: {url}")
        parts = url.split(":")
        domain = parts[0].replace("git@", "https://")
        repo_path = parts[1].removesuffix(".git")
        return f"{domain}/{repo_path}"

    def view_url(self, version: str | None = None) -> str | None:
        """
        Return a URL for viewing the DAGs in the repository.

        This method is deprecated and will be removed when the minimum supported Airflow version is 3.1.
        Use `view_url_template` instead.
        """
        if not version:
            return None
        template = self.view_url_template()
        if not template:
            return None
        if not self.subdir:
            # remove {subdir} from the template if subdir is not set
            template = template.replace("/{subdir}", "")
        return template.format(version=version, subdir=self.subdir)

    def view_url_template(self) -> str | None:
        if hasattr(self, "_view_url_template") and self._view_url_template:
            # Because we use this method in the view_url method, we need to handle
            # backward compatibility for Airflow versions that doesn't have the
            # _view_url_template attribute. Should be removed when we drop support for Airflow 3.0
            return self._view_url_template

        if not self.repo_url:
            return None

        url = self.repo_url
        if url.startswith("git@"):
            url = self._convert_git_ssh_url_to_https(url)
        if url.endswith(".git"):
            url = url[:-4]

        parsed_url = urlparse(url)
        host = parsed_url.hostname
        if not host:
            return None

        if parsed_url.username or parsed_url.password:
            new_netloc = host
            if parsed_url.port:
                new_netloc += f":{parsed_url.port}"
            url = parsed_url._replace(netloc=new_netloc).geturl()

        host_patterns = {
            "github.com": f"{url}/tree/{{version}}",
            "gitlab.com": f"{url}/-/tree/{{version}}",
            "bitbucket.org": f"{url}/src/{{version}}",
        }

        for allowed_host, template in host_patterns.items():
            if host == allowed_host or host.endswith(f".{allowed_host}"):
                if self.subdir:
                    return f"{template}/{self.subdir}"
                return template
        return None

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
"""A pydantic-ai workspace backend whose files live in a Git repository."""

from __future__ import annotations

import atexit
import contextlib
import hashlib
import json
import logging
import os
import posixpath
import random
import shutil
import stat
import subprocess
import tempfile
import time
import weakref
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any
from urllib.parse import urlsplit

from pydantic_ai.workspaces import FileEntry, WorkspaceError, WorkspaceRef

from airflow.providers.common.ai.utils.masking import mask_secrets
from airflow.providers.common.ai.utils.toolset_base import AirflowToolset
from airflow.providers.common.compat.sdk import AirflowNotFoundException, get_current_context, mask_secret

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

    from git import Repo

log = logging.getLogger(__name__)

# The sidecar file pydantic-ai-harness's ``FileMemoryStore`` keeps its write receipts in. It is a private
# constant of the harness (``_OPERATIONS_NAME``), but the ``FileMemoryStore`` docstring names the file.
# The backend needs the name to push a receipt together with the file it describes, which is what
# keeps a retried write from being applied twice. If the harness renames the file, the new name is
# treated like any other file: each write becomes up to three commits, each with a push of its own,
# the history gets noisier, and nothing is lost. A test compares this value with the harness's.
_OPERATIONS_FILE = ".memory-operations.json"
_REF_PROVIDER = "airflow-git"
# A git network operation that takes longer than this is killed, so a hung push cannot hold the
# process-wide lock of ``AirflowToolset.run_blocking`` forever.
_NETWORK_TIMEOUT = 300.0
# How long to wait for a killed git command to be gone. In an uninterruptible sleep, such as on a dead
# network file system, it stays for longer.
_KILL_TIMEOUT = 10.0
# The longest wait before a refused writer reads the remote again. The wait is random, so that writers
# that were refused together do not all push again at the same moment.
_MAX_RESYNC_WAIT = 0.5
# GitHub answers "Repository not found" for a few seconds to an App installation token that was just
# created. The waits between the attempts, in seconds, are those of the bundle of the git provider.
_NEW_APP_TOKEN_WAITS = (2.0, 4.0, 8.0, 15.0)
# A refusal after this time is not explained by the age of the token.
_NEW_APP_TOKEN_AGE = 60.0
_DEFAULT_AUTHOR_NAME = "Airflow"
_DEFAULT_AUTHOR_EMAIL = "airflow@localhost"
# ``GIT_LITERAL_PATHSPECS`` makes ``git add`` and ``git rm`` take a file name literally, so a name
# such as ``notes[1].md`` is not read as a wildcard that stages other files.
# ``GIT_TRACE_REDACT=1`` is git's default, which hides credentials in its trace output. It is set here
# only to override a worker whose environment sets it to 0.
_GIT_ENV = {"GIT_LITERAL_PATHSPECS": "1", "GIT_TERMINAL_PROMPT": "0", "GIT_TRACE_REDACT": "1"}
# Written to .git/info/attributes, which beats the .gitattributes files of the repository: whatever the
# remote asks for, bytes are stored and read back exactly as written, and no filter driver that the
# worker configured (git-lfs, for example) runs.
_INFO_ATTRIBUTES = "* -text -filter -ident -working-tree-encoding -diff -merge\n"
# A missing extra is reported as ValueError, not AirflowOptionalProviderFeatureException:
# _ensure_checkout_sync passes only a plain ValueError through, and reduces any other exception to its
# type name, which would drop the hint about the extra.
_IMPORT_FAILED = (
    "GitWorkspaceBackend needs GitPython and a git executable on the PATH, and importing GitPython failed: {exc}. "
    "Install the 'memory-git' extra: pip install 'apache-airflow-providers-common-ai[memory-git]'."
)
_GIT_MISSING = "The git executable was not found on this worker; GitWorkspaceBackend needs git 2.31 or newer."
_EXTRA_HINT = "Install the 'memory-git' extra: pip install 'apache-airflow-providers-common-ai[memory-git]'."


class _GitFailure(Exception):
    """A failed git command, with the text of the error already stripped of credentials."""

    def __init__(self, message: str, stdout: str = "", *, timed_out: bool = False) -> None:
        super().__init__(message)
        self.stdout = stdout
        self.timed_out = timed_out


class _GitMissing(_GitFailure):
    """The git executable could not be started, so no command ran."""

    def __init__(self) -> None:
        super().__init__(_GIT_MISSING)


def _flatten_to_single_line(value: object) -> str:
    return str(value).replace("\r", " ").replace("\n", " ")


def _remove_own_directory(path: str, owner_pid: int) -> None:
    """Remove ``path``, unless this is a forked process that inherited the exit hook of the owner."""
    if os.getpid() == owner_pid:
        shutil.rmtree(path, ignore_errors=True)


class GitWorkspaceBackend:
    """
    Keep an agent's workspace files in a Git repository, with a commit for each change.

    .. note::

        Experimental: this can change or be removed in a minor release of this provider.
        See :ref:`howto/stability`.

    Implements pydantic-ai's ``WorkspaceBackend``, ``SupportsFilesystem`` and ``SupportsRealpath``
    protocols on a local checkout of ``branch``. Every write or delete that changes a file is
    committed and pushed before the call returns. There is no shell: it cannot run commands.

    Nothing is looked up when the object is built, so it can be created in a Dag file. On the first
    operation, in the task, the backend creates a shallow checkout in a temporary directory and
    takes credentials from ``conn_id``. ``branch`` must already exist in the repository; the backend
    never creates it. A clone that times out is not tried again by the same object: every later
    operation fails at once with the same error. The checkout is removed when this object is garbage
    collected or the interpreter exits. ``repo_url``, ``branch``, ``push_branch`` and ``conn_id``
    are not templated.

    After a push that failed, the backend looks at where the branch is on the remote. If someone
    else moved it, nothing is merged: the backend resets its checkout to the remote and raises
    ``MemoryConflictError``, which the memory tools answer by reading the file again and applying
    the edit again. If ``push_branch`` was deleted, the same happens with the state of ``branch``.
    If the checkout cannot be updated, it is dropped, ``WorkspaceError`` is raised, and the next
    operation clones again. If the commit is on the remote, the write succeeded. If the branch did
    not move, as with branch protection or a connection that broke, or if the remote cannot be read,
    the checkout is rolled back to the last state known to match the remote, or dropped if
    ``push_branch`` does not exist yet and ``branch`` moved, and ``WorkspaceError`` is raised. After
    a failed or cancelled write or delete the checkout holds no commit that was not pushed and no
    uncommitted change to a note. A read made while a write is in progress waits for it to finish or
    to be rolled back. A write whose outcome was not confirmed, such as a push that timed out, can
    already be on the remote.

    ``FileMemoryStore`` also keeps a ``.memory-operations.json`` file of write receipts, wherever
    its directory is in the repository; the backend commits it on its own, right after the next
    change to a file, and pushes both commits together, so a write that a durable agent run repeats
    after a task retry is recognized in a new checkout, also when someone edited the note since, and
    the commit of a note can be reverted without the receipts. A write that does not change the file
    makes no commit.

    The commit message names the path and, inside a task, the Dag, task, run, map index and try as
    trailers such as ``Airflow-Run-Id``.

    Paths with a part that starts with ``.git`` (in any letter case) are refused with
    ``ValueError``, and such entries are not listed. So are paths outside the checkout, including
    those that reach outside through a symbolic link. The hooks of the repository are never run. Use
    one ``GitWorkspaceBackend`` for one ``FileMemoryStore``. Empty directories are not tracked by
    Git, so one made with ``make_dir`` alone is gone the next time the repository is cloned. A write
    that fails can likewise leave the empty directories it made in the checkout, until the checkout
    is gone.

    The worker needs ``git`` 2.31 or newer, and the ``memory-git`` extra of this provider.

    :param repo_url: Repository to clone and push to, such as ``https://github.com/acme/memory.git``.
        Credentials do not belong in it; use ``conn_id``.
    :param branch: Branch to read from. It must exist.
    :param push_branch: Branch to push to, or ``None`` to push to ``branch``. When it exists in the
        repository, the checkout starts from it instead of from ``branch``; otherwise the first push
        creates it from ``branch``. When it is deleted while the task runs, the next write starts
        again from ``branch``, and notes that were not merged are not restored.
    :param conn_id: Airflow ``git`` connection for the credentials, or ``None`` to rely on the git
        configuration of the worker.
    :param author_name: Name of the author and committer of every commit.
    :param author_email: Email of the author and committer of every commit.
    """

    def __init__(
        self,
        repo_url: str,
        *,
        branch: str = "main",
        push_branch: str | None = None,
        conn_id: str | None = None,
        author_name: str = _DEFAULT_AUTHOR_NAME,
        author_email: str = _DEFAULT_AUTHOR_EMAIL,
    ) -> None:
        if not repo_url or not repo_url.strip():
            raise ValueError("repo_url must not be empty.")
        if repo_url.startswith("-"):
            raise ValueError("repo_url must not start with '-'.")
        parts = urlsplit(repo_url)
        if parts.password or (parts.scheme in ("http", "https") and "@" in parts.netloc):
            raise ValueError("repo_url must not carry credentials; pass conn_id= instead.")
        if conn_id and parts.scheme == "http":
            raise ValueError(
                f"Refusing to send the credentials of conn_id {conn_id!r} over plain http://; use an "
                "https:// URL, or an ssh URL with a key on the connection."
            )
        if parts.query or parts.fragment:
            raise ValueError("repo_url must not have a query or a fragment.")
        for name, value in (("branch", branch), ("push_branch", push_branch)):
            if value is not None and (not value or value.startswith("-")):
                raise ValueError(f"{name} must not be empty or start with '-', got {value!r}.")
        if not author_name or not author_email:
            raise ValueError("author_name and author_email must not be empty.")
        self._repo_url = repo_url
        self._branch = branch
        self._push_branch = push_branch or None
        self._conn_id = conn_id or None
        self._author_name = author_name
        self._author_email = author_email
        self._ref = WorkspaceRef(provider=_REF_PROVIDER, id=f"{repo_url}#{branch}")
        self._init_runtime_state()

    def _init_runtime_state(self) -> None:
        self._root: str | None = None
        # Kept when the checkout is dropped, so that the next one gets the same path.
        self._base_dir: str | None = None
        self._repo: Repo | None = None
        self._hook: Any = None
        # When the hook created its GitHub App token, or None if that is not known or no longer matters.
        self._app_token_created_at: float | None = None
        # The commit the checkout is known to share with the remote: where a failed push rolls back to.
        self._tip: str | None = None
        # The commit of the target branch on the remote, as far as known; None if it has no such branch.
        self._remote_tip: str | None = None
        self._finalizer: weakref.finalize | None = None
        # The error of a clone that timed out. It is raised again instead of waiting for the remote again.
        self._clone_timeout: str | None = None
        # Where FileMemoryStore keeps its receipts: at its own directory, not next to each note.
        self._receipt_paths: set[str] = set()

    def __getstate__(self) -> dict[str, Any]:
        # Only the configuration travels. A copy that shared the checkout would delete it when it
        # was garbage collected.
        return {
            "repo_url": self._repo_url,
            "branch": self._branch,
            "push_branch": self._push_branch,
            "conn_id": self._conn_id,
            "author_name": self._author_name,
            "author_email": self._author_email,
        }

    def __setstate__(self, state: dict[str, Any]) -> None:
        GitWorkspaceBackend.__init__(
            self,
            state["repo_url"],
            branch=state["branch"],
            push_branch=state["push_branch"],
            conn_id=state["conn_id"],
            author_name=state["author_name"],
            author_email=state["author_email"],
        )

    def __repr__(self) -> str:
        push = f", push_branch={self._push_branch!r}" if self._push_branch else ""
        conn = f", conn_id={self._conn_id!r}" if self._conn_id else ""
        return f"{type(self).__name__}({self._repo_url!r}, branch={self._branch!r}{push}{conn})"

    @property
    def ref(self) -> WorkspaceRef:
        return self._ref

    @property
    def _target_branch(self) -> str:
        return self._push_branch or self._branch

    # ------------------------------------------------------------------
    # The workspace protocol.
    # ------------------------------------------------------------------

    async def working_dir(self) -> str:
        return await self._get_checkout_root()

    # Every operation but ``working_dir`` goes through ``run_blocking``, the lock a write holds from
    # before it replaces a file until its push succeeded or its rollback finished. A read takes the
    # same lock, so it never sees a write that is half done.

    async def read_bytes(self, path: str) -> bytes:
        return await AirflowToolset.run_blocking(self._read_bytes_sync, path)

    async def write_bytes(self, path: str, data: bytes) -> None:
        await AirflowToolset.run_blocking(self._write_bytes_sync, path, data)

    async def stat(self, path: str) -> FileEntry:
        return await AirflowToolset.run_blocking(self._stat_sync, path)

    async def list_dir(self, path: str) -> Sequence[FileEntry]:
        return await AirflowToolset.run_blocking(self._list_dir_sync, path)

    async def make_dir(self, path: str) -> None:
        await AirflowToolset.run_blocking(self._make_dir_sync, path)

    async def remove(self, path: str) -> None:
        await AirflowToolset.run_blocking(self._remove_sync, path)

    async def exists(self, path: str) -> bool:
        return await AirflowToolset.run_blocking(self._exists_sync, path)

    async def realpath(self, path: str) -> str:
        return await AirflowToolset.run_blocking(self._resolve_realpath_sync, path)

    # ------------------------------------------------------------------
    # Paths.
    # ------------------------------------------------------------------

    async def _get_checkout_root(self) -> str:
        """Return the real path of the checkout, creating it on first use."""
        if self._root is not None:
            return self._root
        return await AirflowToolset.run_blocking(self._ensure_checkout_sync)

    @staticmethod
    def _is_git_name(name: str) -> bool:
        # Case-insensitive: on a case-insensitive file system ``.GIT`` is the ``.git`` directory.
        # ``.gitignore`` is refused too, since a ``*`` written to it would silently stop later
        # notes from being committed.
        return name.casefold().startswith(".git")

    def _refuse_git_parts(self, relative: str, path: str) -> None:
        if any(self._is_git_name(part) for part in relative.split("/")):
            raise ValueError(f"{path!r} has a part that starts with '.git', which is not allowed.")

    def _check_path(self, path: str, root: str, *, resolve: bool = True) -> str:
        """Return the normalized ``path`` if it is inside the checkout, or refuse it."""
        if not posixpath.isabs(path):
            raise ValueError(f"{path!r} is not an absolute path.")
        normal = posixpath.normpath(path)
        if normal != root:
            if not normal.startswith(f"{root}/"):
                raise ValueError(f"{path!r} is outside {root}.")
            self._refuse_git_parts(normal[len(root) + 1 :], path)
        if resolve:
            self._confine(os.path.realpath(normal), root, path)
        return normal

    def _confine(self, real: str, root: str, path: str) -> None:
        """Refuse a resolved path that left the checkout or lies in git's own files."""
        if real == root:
            return
        if not real.startswith(f"{root}/"):
            raise ValueError(f"{path!r} resolves outside {root}.")
        self._refuse_git_parts(real[len(root) + 1 :], path)

    # ------------------------------------------------------------------
    # Operations that read files. Each runs in a worker thread, under the lock of ``run_blocking``.
    # They do what pydantic-ai's ``LocalWorkspaceBackend`` does, and raise the same errors.
    # ------------------------------------------------------------------

    def _read_bytes_sync(self, path: str) -> bytes:
        target = self._check_path(path, self._ensure_checkout_sync())
        # O_NONBLOCK lets a FIFO or a device be inspected without blocking on it.
        descriptor = os.open(target, os.O_RDONLY | os.O_NONBLOCK)
        try:
            mode = os.fstat(descriptor).st_mode
            if stat.S_ISDIR(mode):
                raise IsADirectoryError(target)
            if not stat.S_ISREG(mode):
                raise OSError(f"not a regular file: {target!r}")
            with open(descriptor, "rb", closefd=False) as file:
                return file.read()
        finally:
            os.close(descriptor)

    def _stat_sync(self, path: str) -> FileEntry:
        target = self._check_path(path, self._ensure_checkout_sync())
        info = os.stat(target)
        is_dir = stat.S_ISDIR(info.st_mode)
        return FileEntry(
            name=posixpath.basename(target), path=target, is_dir=is_dir, size=None if is_dir else info.st_size
        )

    def _list_dir_sync(self, path: str) -> list[FileEntry]:
        target = self._check_path(path, self._ensure_checkout_sync())
        with os.scandir(target) as scan:
            children = sorted(scan, key=lambda child: child.path)
        entries: list[FileEntry] = []
        for child in children:
            if self._is_git_name(child.name):
                continue
            try:
                is_dir = child.is_dir()
            except OSError:
                # A symbolic link loop has no target to resolve; the entry is kept, not the failure.
                is_dir = False
            try:
                # stat, not lstat: a link to a file reports the size of the file, as ``stat`` does.
                size = None if is_dir else child.stat().st_size
            except OSError:
                # A broken link must not fail the whole listing.
                size = None
            entries.append(FileEntry(name=child.name, path=child.path, is_dir=is_dir, size=size))
        return entries

    def _make_dir_sync(self, path: str) -> None:
        Path(self._check_path(path, self._ensure_checkout_sync())).mkdir(parents=True, exist_ok=True)

    def _exists_sync(self, path: str) -> bool:
        return Path(self._check_path(path, self._ensure_checkout_sync())).exists()

    def _resolve_realpath_sync(self, path: str) -> str:
        # Only the spelling is checked here: FileMemoryStore judges where the resolved path ends up.
        return os.path.realpath(self._check_path(path, self._ensure_checkout_sync(), resolve=False))

    # ------------------------------------------------------------------
    # Operations that change files. Each runs in a worker thread.
    # ------------------------------------------------------------------

    def _write_bytes_sync(self, path: str, data: bytes) -> None:
        root = self._ensure_checkout_sync()
        real = os.path.realpath(self._check_path(path, root))
        self._refuse_other_spelling(real, root, path)
        try:
            os.makedirs(os.path.dirname(real), exist_ok=True)
        except FileExistsError:
            raise NotADirectoryError(path) from None
        if os.path.exists(real) and not os.path.isfile(real) and not os.path.isdir(real):
            raise OSError(f"not a regular file: {path!r}")
        if os.path.isdir(real):
            raise IsADirectoryError(path)
        self._replace_file(real, data, root)
        relative = os.path.relpath(real, root)
        if os.path.basename(real) == _OPERATIONS_FILE:
            # A receipt is committed and pushed after the next change to a file, by the write of that file.
            self._receipt_paths.add(relative)
            return
        self._commit_and_push_sync(relative, version=hashlib.sha256(data).hexdigest())

    @staticmethod
    def _replace_file(real: str, data: bytes, root: str) -> None:
        # Written beside the other git files and moved into place, so a full disk cannot leave a
        # truncated note, and ``git add --all`` never sees the temporary file.
        descriptor, temporary = tempfile.mkstemp(prefix="airflow-write-", dir=os.path.join(root, ".git"))
        try:
            with os.fdopen(descriptor, "wb") as file:
                file.write(data)
            mode = stat.S_IMODE(os.stat(real).st_mode) if os.path.exists(real) else 0o644
            os.chmod(temporary, mode)
            os.replace(temporary, real)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(temporary)
            raise

    @staticmethod
    def _refuse_other_spelling(
        real: str, root: str, path: str, listings: dict[str, set[str]] | None = None
    ) -> None:
        """
        Refuse a path that names an existing file or directory under another spelling.

        On a file system that ignores letter case or Unicode normalization, ``Notes.md`` opens
        ``notes.md``, but git tracks the spelling it was given, so the change would never be
        committed. The existing name is not used instead: the caller would think it wrote another file.
        ``listings`` caches the names of each directory, for a caller that checks many paths.
        """
        if real == root:
            return
        current = root
        parts = real[len(root) + 1 :].split("/")
        for index, part in enumerate(parts):
            candidate = os.path.join(current, part)
            if not os.path.lexists(candidate):
                return
            try:
                if listings is None:
                    names = set(os.listdir(current))
                else:
                    if current not in listings:
                        listings[current] = set(os.listdir(current))
                    names = listings[current]
            except OSError:
                return
            if part not in names:
                wanted = os.lstat(candidate)
                actual = next(
                    (
                        name
                        for name in names
                        if os.path.samestat(os.lstat(os.path.join(current, name)), wanted)
                    ),
                    part,
                )
                # The rest of the path is named only if it exists: through a link spelled with the
                # wrong case, it may not.
                existing = posixpath.join(*parts[:index], actual, *parts[index + 1 :])
                if not os.path.lexists(os.path.join(root, existing)):
                    existing = posixpath.join(*parts[:index], actual)
                # ascii(), so that two forms of one name (composed and decomposed) look different.
                raise WorkspaceError(
                    f"{ascii(path)} is the existing {ascii(existing)} "
                    "with other spelling (letter case or Unicode form), and this file system treats "
                    "them as one file. "
                    "Use the existing spelling."
                )
            current = candidate

    def _remove_sync(self, path: str) -> None:
        root = self._ensure_checkout_sync()
        normal = self._check_path(path, root, resolve=False)
        if normal == root:
            raise ValueError(f"{path!r} is the working directory and cannot be removed.")
        # Resolve the parent only: removing a symbolic link removes the link, not what it points to.
        parent = os.path.realpath(posixpath.dirname(normal))
        self._confine(parent, root, path)
        target = os.path.join(parent, posixpath.basename(normal))
        # Without this, ``Notes.md`` would delete ``notes.md`` on disk while git removes nothing.
        self._refuse_other_spelling(target, root, path)
        # Outside the ``try``: a missing path raises its own error, and nothing is removed yet.
        os.lstat(target)
        relative = os.path.relpath(target, root)
        try:
            if os.path.isdir(target) and not os.path.islink(target):
                shutil.rmtree(target)
            else:
                os.unlink(target)
        except BaseException as exc:
            # A removal that stopped part way left deleted files that nothing has staged: restore them.
            self._rollback()
            if not isinstance(exc, Exception):
                raise
            log.debug("Removing %r failed", relative, exc_info=exc)
            error = WorkspaceError(f"Could not remove {relative!r}: {type(exc).__name__}")
        else:
            self._commit_and_push_sync(relative, version=None)
            return
        self._log_failure(str(error))
        # Raised here, not in the handler above, so it carries no chained exception.
        raise error

    # ------------------------------------------------------------------
    # Git.
    # ------------------------------------------------------------------

    def _scrub(self, text: str) -> str:
        """Take the token and any url the git provider built out of an error message."""
        hook = self._hook
        if hook is not None:
            # The url first: it may hold the token, and masking the token would stop it matching.
            if hook.repo_url and hook.repo_url != self._repo_url:
                text = text.replace(hook.repo_url, self._repo_url)
            if hook.auth_token:
                text = text.replace(hook.auth_token, "***")
        return text

    def _log_failure(self, message: str) -> None:
        """Warn in the task log, because ``Memory`` can go on without a word about the reason."""
        log.warning("%s", mask_secrets(self._scrub(message)))

    def _run_git(self, *args: str, env: Mapping[str, str] | None = None, cwd: str | None = None) -> str:
        """Run a local git command, in the checkout unless ``cwd`` is given."""
        try:
            from git import Git, GitCommandError, GitCommandNotFound
        except ImportError as exc:
            raise ValueError(_IMPORT_FAILED.format(exc=exc)) from exc
        if cwd is not None:
            runner = Git(cwd)
        elif self._repo is not None:
            runner = self._repo.git
        else:
            raise RuntimeError("The checkout does not exist yet.")
        try:
            return runner.execute(
                [Git.GIT_PYTHON_GIT_EXECUTABLE, *args],
                env={**_GIT_ENV, **(env or {})},
            )
        except (GitCommandNotFound, PermissionError):
            failure: _GitFailure = _GitMissing()
        except GitCommandError as exc:
            # Built outside the ``except`` block, so the raised failure carries no chained error
            # whose text has not been through ``_scrub``.
            failure = _GitFailure(self._scrub(str(exc)), self._scrub(exc.stdout or ""))
        raise failure

    @contextlib.contextmanager
    def _get_network_env(self) -> Iterator[dict[str, str]]:
        """Yield the environment for a git command that talks to the remote."""
        if self._conn_id is None:
            yield {}
            return
        if self._hook is None:
            try:
                from airflow.providers.git.hooks.git import GitHook
            except ImportError as exc:
                raise ValueError(
                    f"GitWorkspaceBackend with conn_id requires the git provider. {_EXTRA_HINT}"
                ) from exc
            try:
                self._hook = GitHook(git_conn_id=self._conn_id, repo_url=self._repo_url)
            except AirflowNotFoundException as exc:
                raise ValueError(f"Connection {self._conn_id!r} not found.") from exc
        # configure_hook_env puts the token in os.environ as well as in hook.env, for as long as the
        # network command runs (up to _NETWORK_TIMEOUT). A subprocess that another thread of this
        # process starts in that time, such as an MCP server or a tool of your own, inherits it.
        # run_blocking's lock only keeps this class's own calls and other toolsets from overlapping.
        expiry = self._hook.github_app_token_exp
        with self._hook.configure_hook_env():
            # A GitHub App installation token is minted here, so the connection did not register it.
            if self._hook.github_app_token_exp != expiry:
                self._app_token_created_at = time.monotonic()
            if self._hook.auth_token:
                mask_secret(self._hook.auth_token)
            yield dict(self._hook.env)

    def _run_network_git(self, *args: str, cwd: str | None = None) -> str:
        """Run a git command that talks to the remote, in the checkout unless ``cwd`` is given."""
        try:
            # Before git starts, so that there is always something to stop it with.
            import psutil  # noqa: F401
        except ImportError as exc:
            raise ValueError(
                f"GitWorkspaceBackend needs psutil to stop a git command that hangs. {_EXTRA_HINT}"
            ) from exc
        from git import Git

        if cwd is None:
            if self._repo is None:
                raise RuntimeError("The checkout does not exist yet.")
            cwd = str(self._repo.working_dir)
        waits = iter(_NEW_APP_TOKEN_WAITS)
        while True:
            try:
                with self._get_network_env() as env:
                    return self._run_with_time_limit(
                        [Git.GIT_PYTHON_GIT_EXECUTABLE or "git", *args],
                        cwd=cwd,
                        env={**os.environ, "LC_ALL": "C", "LANGUAGE": "C", **_GIT_ENV, **env},
                    )
            except _GitFailure as exc:
                if not self._can_be_too_new_a_token(exc):
                    raise
                wait = next(waits, None)
                if wait is None:
                    # The next command does not go through all the waits again.
                    self._app_token_created_at = None
                    raise
            # Outside the environment of the hook, so the token is not in os.environ for longer.
            time.sleep(wait)

    def _can_be_too_new_a_token(self, failure: _GitFailure) -> bool:
        """Whether a command can have failed because GitHub does not know the token of its App yet."""
        return (
            self._app_token_created_at is not None
            and self._hook.uses_github_app_auth
            and not failure.timed_out
            and time.monotonic() - self._app_token_created_at <= _NEW_APP_TOKEN_AGE
            # git push --porcelain marks a ref that the remote refused: the token was good enough to ask.
            and not any(line.startswith("!") for line in failure.stdout.splitlines())
        )

    def _get_remote_heads(self, remote: str, *branches: str, cwd: str | None = None) -> dict[str, str]:
        """Return the commit of each of ``branches`` that exists in ``remote``."""
        wanted = {f"refs/heads/{branch}": branch for branch in branches}
        listing = self._run_network_git("ls-remote", "--heads", remote, *wanted, cwd=cwd)
        heads = {}
        for line in listing.split("\n"):
            commit, _, ref = line.partition("\t")
            # git compares the end of the names, so other branches can be listed too.
            if ref in wanted:
                heads[wanted[ref]] = commit
        return heads

    def _get_remote_tips(self) -> tuple[str | None, str | None]:
        """Return the commits of the target branch and of ``branch`` on the remote now, ``None`` for a missing one."""
        heads = self._get_remote_heads("origin", self._target_branch, self._branch)
        return heads.get(self._target_branch), heads.get(self._branch)

    def _fetch_head_of(self, source: str) -> str:
        """Fetch the last commit of ``source``, or of ``branch`` if ``source`` is gone; return which one it was."""
        try:
            self._run_network_git("fetch", "--quiet", "--depth=1", "origin", f"refs/heads/{source}")
        except _GitFailure as exc:
            if exc.timed_out or source == self._branch or self._get_remote_tips()[0] is not None:
                raise
            # push_branch was deleted after it was looked up.
            source = self._branch
            self._run_network_git("fetch", "--quiet", "--depth=1", "origin", f"refs/heads/{source}")
        return source

    def _run_with_time_limit(self, command: list[str], *, cwd: str, env: Mapping[str, str]) -> str:
        """Run ``command`` and return its output; stop it and its child processes after ``_NETWORK_TIMEOUT``."""
        # Files, not pipes: a process that git leaves behind can keep a pipe open long after git is done.
        with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
            try:
                # Not in a session or process group of its own: the supervisor stops a task by signalling
                # the process group of the task, and git would then stay behind on the worker.
                process = subprocess.Popen(
                    command, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=output, stderr=errors
                )
            except (FileNotFoundError, PermissionError) as exc:
                # A working directory that is gone raises the same error, with its own name in it.
                if exc.filename != command[0]:
                    raise
                process = None
            if process is None:
                raise _GitMissing()
            try:
                process.wait(timeout=_NETWORK_TIMEOUT)
            except BaseException as exc:
                self._stop_process_tree(process)
                if not isinstance(exc, subprocess.TimeoutExpired):
                    raise
                failure = _GitFailure(
                    self._scrub(
                        f"{' '.join(command)} did not finish in {_NETWORK_TIMEOUT:g} seconds and was stopped"
                    ),
                    timed_out=True,
                )
            else:
                stdout, stderr = self._read_output(output), self._read_output(errors)
                if process.returncode == 0:
                    return stdout
                # ``git push --porcelain`` gives the reason of a refusal on stdout, and the remote's own
                # message on stderr.
                details = [f"{' '.join(command)} failed with exit code {process.returncode}"]
                for name, text in (("stdout", stdout), ("stderr", stderr)):
                    if text.strip():
                        details.append(f"{name}: {text.strip()}")
                failure = _GitFailure(self._scrub("\n".join(details)), self._scrub(stdout))
        # Raised here, not in the handler above, so it carries no chained exception.
        raise failure

    @staticmethod
    def _read_output(file: IO[bytes]) -> str:
        # Without a seek: a process that git left running shares the position of the file, and would write
        # over what is there.
        descriptor = file.fileno()
        return os.pread(descriptor, os.fstat(descriptor).st_size, 0).decode("utf-8", errors="replace")

    @staticmethod
    def _stop_process_tree(process: subprocess.Popen[bytes]) -> None:
        import psutil

        # Listed before any of them is killed: a process whose parent is gone is no longer found.
        # git runs its transport (git-remote-https, ssh) as a child, which would go on without it.
        children: list[psutil.Process] = []
        with contextlib.suppress(psutil.Error):
            children = psutil.Process(process.pid).children(recursive=True)
        process.kill()
        for child in children:
            with contextlib.suppress(psutil.Error):
                child.kill()
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(timeout=_KILL_TIMEOUT)

    def _ensure_checkout_sync(self) -> str:
        if self._root is not None:
            return self._root
        if self._clone_timeout is not None:
            log.debug("Not cloning %s again after a clone that timed out", self._repo_url)
            raise WorkspaceError(self._clone_timeout)
        self._base_dir = base_dir = self._make_base_dir()
        self._finalizer = weakref.finalize(self, _remove_own_directory, base_dir, os.getpid())
        # weakref registers its own exit hook once per process. A forked task process drops the hooks it
        # inherited, and weakref does not register again if the parent had used it.
        atexit.register(self._finalizer)
        try:
            self._root = self._create_checkout(base_dir)
        except BaseException as exc:
            self._discard_checkout()
            if isinstance(exc, _GitFailure):
                failure = f"Could not clone {self._repo_url}: {exc}"
                if exc.timed_out:
                    self._clone_timeout = failure
            elif isinstance(exc, Exception) and type(exc) is not ValueError:
                # Its text may come from a provider or a library and may hold anything, so the
                # model gets the type only. A plain ValueError is how our own and the git provider's
                # misconfiguration is reported; a subclass (a validation error, an invalid url) may
                # carry the data that was rejected.
                log.debug("Cloning %s failed", self._repo_url, exc_info=exc)
                failure = f"Could not clone {self._repo_url}: {type(exc).__name__}"
            else:
                if isinstance(exc, Exception):
                    self._log_failure(f"Could not clone {self._repo_url}: {exc}")
                raise
        else:
            return self._root
        self._log_failure(failure)
        # Raised here, not in the handler above, so it carries no chained exception.
        raise WorkspaceError(failure)

    def _make_base_dir(self) -> str:
        """Make the directory that holds the checkout, at the path of the dropped one if there was one."""
        if self._base_dir is not None:
            # An operation that got the path of the old checkout and waits for its turn can go on. If the
            # path is taken, such as by a process that this one was forked from, it is left alone.
            with contextlib.suppress(OSError):
                os.mkdir(self._base_dir, 0o700)
                return self._base_dir
        return tempfile.mkdtemp(prefix="airflow-agent-memory-")

    def _create_checkout(self, base_dir: str) -> str:
        try:
            from git import GitCommandNotFound, Repo
        except ImportError as exc:
            raise ValueError(_IMPORT_FAILED.format(exc=exc)) from exc

        checkout = os.path.join(base_dir, "checkout")
        # An empty directory outside the checkout: no hook of the repository is ever run.
        hooks = os.path.join(base_dir, "hooks")
        os.mkdir(checkout)
        os.mkdir(hooks)
        for branch in {self._branch, self._target_branch}:
            try:
                self._run_git("check-ref-format", f"refs/heads/{branch}", cwd=base_dir)
            except _GitMissing:
                raise
            except _GitFailure:
                raise ValueError(f"{branch!r} is not a valid branch name.") from None
        # Not in the working directory of the worker, which can be a repository with its own settings.
        heads = self._get_remote_heads(self._repo_url, self._branch, self._target_branch, cwd=base_dir)
        if self._branch not in heads:
            raise ValueError(
                f"Branch {self._branch!r} does not exist in {self._repo_url}. Create it first; "
                "GitWorkspaceBackend does not create branches."
            )
        # A checkout cannot fetch from a repository with another object format. Both are named, because
        # the default of the worker can be either. A SHA-256 id has 64 hex digits.
        object_format = "sha256" if len(heads[self._branch]) == 64 else "sha1"
        try:
            self._repo = Repo.init(checkout, object_format=object_format)
        except GitCommandNotFound:
            raise _GitMissing() from None
        os.makedirs(os.path.join(checkout, ".git", "info"), exist_ok=True)
        with open(os.path.join(checkout, ".git", "info", "attributes"), "w", encoding="utf-8") as attributes:
            attributes.write(_INFO_ATTRIBUTES)
        self._run_git("config", "core.hooksPath", hooks)
        # Git on macOS would otherwise turn a decomposed file name into the composed one when it
        # stages it, and add a second file instead of updating the tracked one.
        self._run_git("config", "core.precomposeunicode", "false")
        self._run_git("remote", "add", "origin", self._repo_url)
        start = self._target_branch if self._target_branch in heads else self._branch
        start = self._fetch_head_of(start)
        self._run_git("checkout", "--quiet", "-B", self._target_branch, "FETCH_HEAD")
        self._tip = self._run_git("rev-parse", "HEAD").strip()
        self._remote_tip = self._tip if start == self._target_branch else None
        real_root = os.path.realpath(checkout)
        porcelain = self._run_git("status", "--porcelain").strip()
        if porcelain:
            log.debug("Fresh checkout is not clean: %s", porcelain)
        collision = bool(porcelain)
        if not collision:
            # Content-identical colliding names leave status clean, but one name is then missing
            # from the directory listing.
            listings: dict[str, set[str]] = {}
            for relative in self._run_git("ls-files", "-z").split("\0"):
                if not relative:
                    continue
                try:
                    self._refuse_other_spelling(
                        os.path.join(real_root, relative), real_root, relative, listings
                    )
                except WorkspaceError:
                    collision = True
                    break
        if collision:
            # Right after a checkout nothing is changed and every tracked name is on disk. If not, the
            # remote probably holds names that this file system treats as one file (README.md and
            # readme.md, or two Unicode forms of one name), so one of them is not what git tracks. A
            # later write would publish that.
            raise _GitFailure(
                "the repository has paths whose names are the same on this file system (letter case "
                "or Unicode form), or the checkout was not clean right after cloning, "
                "so it cannot be used here."
            )
        return real_root

    def _discard_checkout(self) -> None:
        if self._finalizer is not None:
            atexit.unregister(self._finalizer)
            self._finalizer()
        self._finalizer = None
        self._root = self._repo = self._tip = self._remote_tip = None
        self._receipt_paths = set()

    def _rollback(self, relative: str | None = None) -> None:
        """
        Return the checkout to the last state known to match the remote, or drop it if that fails.

        ``relative`` is the path being written: a file git would not stage is not tracked, so
        ``reset --hard`` leaves it behind, and it is removed here. So is a file of receipts, which can
        already say that the write is done, and a retry would then not apply it again.
        """
        if self._repo is None:
            # Already dropped, after a failed update from the remote or a push that cannot succeed from it.
            return
        written, self._receipt_paths = self._receipt_paths, set()
        if relative is not None:
            written.add(relative)
        try:
            self._run_git("reset", "--quiet", "--hard", str(self._tip))
            for path in written:
                self._remove_if_untracked(path)
        except BaseException as exc:
            # Not only a failed git command: git may not start at all, and then a commit that was not
            # pushed would stay, and the next write would publish it.
            self._discard_checkout()
            if not isinstance(exc, Exception):
                raise

    def _remove_if_untracked(self, relative: str) -> None:
        root = self._root
        if root is None:
            return
        target = os.path.join(root, relative)
        if not os.path.lexists(target) or os.path.isdir(target) and not os.path.islink(target):
            return
        try:
            self._refuse_other_spelling(target, root, relative)
        except WorkspaceError:
            # On a file system that ignores case, the file found here is a tracked one under
            # another spelling, which ``ls-files`` below could not tell.
            return
        # Empty output means git does not track the path. A failing git raises, and the checkout is
        # then dropped, rather than the file being taken for an untracked one and deleted.
        if not self._run_git("ls-files", "--", relative).strip():
            with contextlib.suppress(OSError):
                os.unlink(target)

    def _build_commit_message(self, subject: str) -> str:
        """Add the trailers that name the running task to ``subject``."""
        try:
            ti = get_current_context()["ti"]
        except RuntimeError:
            # Not inside a task: there is no task instance to name.
            return subject
        trailers: list[tuple[str, object]] = [
            ("Airflow-Dag-Id", ti.dag_id),
            ("Airflow-Task-Id", ti.task_id),
            ("Airflow-Run-Id", ti.run_id),
        ]
        if ti.map_index is not None and ti.map_index >= 0:
            trailers.append(("Airflow-Map-Index", ti.map_index))
        trailers.append(("Airflow-Try-Number", ti.try_number))
        # A run id is user input; one line each keeps it from forging another trailer.
        return (
            subject
            + "\n\n"
            + "\n".join(f"{key}: {_flatten_to_single_line(value)}" for key, value in trailers)
        )

    def _commit_and_push_sync(self, relative: str, *, version: str | None) -> None:
        """
        Commit the change to ``relative`` and the write receipts, and push both, or leave nothing behind.

        ``version`` is the SHA-256 of the bytes that were written, or ``None`` if the path was removed.
        """
        error: Exception | None
        try:
            error = self._stage_commit_push(relative, version=version)
        except BaseException as exc:
            # Whatever went wrong, no staged change or commit may stay for the next write to publish.
            self._rollback(relative)
            if not isinstance(exc, Exception):
                raise
            if isinstance(exc, _GitFailure):
                detail = self._scrub(str(exc))
            else:
                # Its text may come from a provider or a library and may hold anything, so the
                # model gets the type only.
                log.debug("Writing %r failed", relative, exc_info=exc)
                detail = type(exc).__name__
            error = WorkspaceError(f"Could not write {relative!r}: {detail}")
        if error is not None:
            # Not for a MemoryConflictError: Memory applies the change again.
            if type(error) is WorkspaceError:
                self._log_failure(str(error))
            # Raised here, not in the handler above, so it carries no chained exception.
            raise error

    def _stage_commit_push(self, relative: str, *, version: str | None) -> Exception | None:
        """Do the work of ``_commit_and_push_sync``; return the error to raise once the checkout is settled."""
        root = self._root
        if root is None:
            raise RuntimeError("The checkout does not exist yet.")
        receipts = sorted(
            path
            for path in self._receipt_paths
            if path != relative and os.path.lexists(os.path.join(root, path))
        )
        if version is None:
            self._run_git("rm", "-r", "--cached", "--quiet", "--ignore-unmatch", "--", relative)
        else:
            self._run_git("add", "--force", "--all", "--", relative)
        if not self._run_git("diff", "--cached", "--name-only", "--", relative).strip():
            # Nothing changed: the receipts stay in the checkout and go with the next real change.
            self._run_git("reset", "--quiet")
            elsewhere = self._find_changes_besides_receipts()
            if elsewhere:
                # The file system gave the write to a file that git tracks under another name.
                self._rollback(relative)
                return WorkspaceError(
                    f"Could not write {relative!r}: the checkout shows {', '.join(map(repr, elsewhere))} "
                    "as changed instead, so the write was not saved."
                )
            return None
        self._commit_staged(
            f"{'Delete' if version is None else 'Update'} agent memory: {_flatten_to_single_line(relative)}"
        )
        if receipts:
            # A commit of its own: every write changes the same file of receipts, so with the receipt in
            # the commit of the note, reverting any note but the last one would be a conflict.
            for path in receipts:
                self._mark_receipt_done(path, relative, version, root)
            self._run_git("add", "--force", "--all", "--", *receipts)
            if self._run_git("diff", "--cached", "--name-only").strip():
                self._commit_staged("Record agent memory receipts")
        commit = self._run_git("rev-parse", "HEAD").strip()
        target = f"refs/heads/{self._target_branch}"
        try:
            self._run_network_git(
                "push",
                "--porcelain",
                "--no-verify",
                # Refused unless the branch is where this checkout last saw it, or still missing if it
                # was. Without it, the push would create a branch again that was deleted meanwhile.
                f"--force-with-lease={target}:{self._remote_tip or ''}",
                "origin",
                f"HEAD:{target}",
            )
        except _GitFailure as exc:
            failure = exc
        else:
            self._record_pushed_commit(commit)
            return None
        # git words a refusal differently from version to version, so the remote is asked instead. Not
        # after a timeout: a remote that hangs would hold the lock for another _NETWORK_TIMEOUT.
        if not failure.timed_out:
            try:
                remote_tip, branch_tip = self._get_remote_tips()
                if remote_tip != commit:
                    time.sleep(random.uniform(0, _MAX_RESYNC_WAIT))
                    if remote_tip == self._remote_tip:
                        # A push can be refused because another one holds the branch and is about to move it.
                        remote_tip, branch_tip = self._get_remote_tips()
            except Exception as exc:
                log.debug("Reading %s after a failed push failed", target, exc_info=exc)
            else:
                if remote_tip == commit:
                    log.info("The push of %r was reported as failed, but it is on the remote", relative)
                    self._record_pushed_commit(commit)
                    return None
                if remote_tip != self._remote_tip:
                    # A push_branch that is gone was merged or given up, so its commits are not used again.
                    source = self._branch if remote_tip is None else self._target_branch
                    return self._resync_after_rejection(relative, source)
                if remote_tip is None and branch_tip != self._tip:
                    # push_branch does not exist yet, and branch is not where this checkout started. If it
                    # was rewritten, every push from this shallow checkout is refused.
                    self._discard_checkout()
        self._rollback(relative)
        return WorkspaceError(f"Could not push {relative!r}: {failure}")

    def _mark_receipt_done(self, receipts_path: str, relative: str, version: str | None, root: str) -> None:
        """
        Set ``done`` in the receipt of the change to ``relative`` that is about to be pushed.

        ``FileMemoryStore`` does that itself when the write returned, which is after the push. A receipt
        on the remote that is not done is only recognized while the note still has the content of that
        write, so a retry after someone edited the note would apply the write again.
        """
        file = os.path.join(root, receipts_path)
        kind = "delete" if version is None else "write"
        directory = os.path.dirname(receipts_path)
        try:
            with open(file, "rb") as content:
                receipts = json.load(content)
            pending = [
                receipt
                for receipt in receipts
                if receipt["done"] is False
                and receipt["kind"] == kind
                and receipt["version"] == version
                and os.path.normpath(os.path.join(directory, receipt["path"])) == relative
            ]
        except (OSError, ValueError, TypeError, KeyError) as exc:
            # A format this code does not know, so it is pushed as the harness wrote it.
            log.debug("Reading the receipts in %s failed", receipts_path, exc_info=exc)
            return
        if pending:
            for receipt in pending:
                receipt["done"] = True
            # Like the harness writes it: it saves the same content again, which must not leave a change.
            self._replace_file(file, json.dumps(receipts).encode(), root)

    def _commit_staged(self, subject: str) -> None:
        self._run_git(
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--quiet",
            "--no-verify",
            "--cleanup=verbatim",
            "-m",
            self._build_commit_message(subject),
            env={
                "GIT_AUTHOR_NAME": self._author_name,
                "GIT_AUTHOR_EMAIL": self._author_email,
                "GIT_COMMITTER_NAME": self._author_name,
                "GIT_COMMITTER_EMAIL": self._author_email,
            },
        )

    def _record_pushed_commit(self, commit: str) -> None:
        self._tip = self._remote_tip = commit
        self._receipt_paths = set()

    def _find_changes_besides_receipts(self) -> list[str]:
        """Tracked files that differ from ``HEAD``, other than the write receipts waiting to be committed."""
        listing = self._run_git("status", "--porcelain", "-z", "--untracked-files=no")
        changed = [entry[3:] for entry in listing.split("\0") if len(entry) > 3]
        return sorted(path for path in changed if path not in self._receipt_paths)

    def _resync_after_rejection(self, relative: str, source: str) -> Exception:
        """
        Take the state of the branch ``source`` from the remote, or of ``branch`` if ``source`` is gone.

        Return the ``MemoryConflictError`` to raise, or a failure after the checkout was dropped.
        """
        try:
            source = self._fetch_head_of(source)
            self._run_git("reset", "--quiet", "--hard", "FETCH_HEAD")
            # Not the commit that ls-remote showed: the branch can have moved again since.
            self._tip = self._run_git("rev-parse", "HEAD").strip()
            self._remote_tip = self._tip if source == self._target_branch else None
            self._receipt_paths = set()
        except BaseException as exc:
            # Not rolled back: a fetch that was killed leaves a lock file behind, such as shallow.lock,
            # and every later fetch in this checkout would fail on it.
            self._discard_checkout()
            if not isinstance(exc, _GitFailure):
                raise
            failure = exc
        else:
            if source == self._target_branch:
                message = (
                    f"{relative!r} was pushed to by someone else first; the checkout now follows the remote."
                )
                log.debug("%s", message)
            else:
                message = (
                    f"{relative!r} was not pushed: the branch {self._target_branch!r} is gone from the "
                    f"remote; the checkout now starts again from {source!r}."
                )
                log.info("%s", message)
            try:
                from pydantic_ai_harness.memory import MemoryConflictError
            except ImportError:
                # Without the harness nothing retries the write: report it as a failed write.
                return WorkspaceError(message)
            return MemoryConflictError(message)
        return WorkspaceError(f"Could not update from the remote after a rejected push: {failure}")

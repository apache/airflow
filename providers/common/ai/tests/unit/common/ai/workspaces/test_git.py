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

import contextlib
import copy
import gc
import hashlib
import json
import os
import pickle
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import anyio
import anyio.to_thread
import psutil
import pytest
from pydantic_ai import Agent
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.workspaces import WorkspaceError, WorkspaceRef
from pydantic_ai.workspaces.conformance import WorkspaceBackendSuite

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.utils import toolset_base
from airflow.providers.common.ai.utils.toolset_base import AirflowToolset
from airflow.providers.common.ai.workspaces import git as git_module
from airflow.providers.common.ai.workspaces.git import _OPERATIONS_FILE, GitWorkspaceBackend
from airflow.providers.common.compat.sdk import AirflowNotFoundException

try:
    from pydantic_ai_harness.memory import FileMemoryStore, Memory, MemoryConflictError, MemoryOperation
    from pydantic_ai_harness.memory._file import _OPERATIONS_NAME
except ImportError:
    FileMemoryStore = Memory = MemoryConflictError = MemoryOperation = _OPERATIONS_NAME = None  # type: ignore[assignment,misc]

try:
    import airflow.providers.git.hooks.git  # noqa: F401

    GIT_PROVIDER_INSTALLED = True
except ImportError:
    GIT_PROVIDER_INSTALLED = False

git = pytest.importorskip("git")
Git = git.Git

requires_harness = pytest.mark.skipif(FileMemoryStore is None, reason="pydantic-ai-harness is not installed")
requires_git_provider = pytest.mark.skipif(
    not GIT_PROVIDER_INSTALLED, reason="apache-airflow-providers-git is not installed"
)

CONTEXT = "airflow.providers.common.ai.workspaces.git.get_current_context"
INITIAL = "Initial note.\n"
NOTE = "The nightly export fails when the disk is full.\n"
_REFUSED = "not an absolute path|is outside|resolves outside|starts with '.git'"
SECRET = "tok-9f3a7c1e5b2d"
CONN_ID = "agent_memory_git_test"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def _isolated_git(monkeypatch):
    # Keep the developer's insteadOf rewrites, commit signing and init.defaultBranch out of the tests.
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_SYSTEM", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")


@pytest.fixture
def scratch(tmp_path, monkeypatch) -> Path:
    """The directory the backend makes its checkouts in, so a test can see what is left of them."""
    directory = tmp_path / "scratch"
    directory.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(directory))
    return directory


def _call_git(*args: str | Path, cwd: Path | None = None) -> str:
    assert cwd is not None or "--git-dir" in args or str(args[0]) in {"clone", "init"}, (
        "a git call without cwd must not touch a work tree"
    )
    result = subprocess.run(["git", *map(str, args)], cwd=cwd, check=True, capture_output=True, text=True)
    return result.stdout.strip()


def _seed(
    remote: Path,
    work: Path,
    files: dict[str, str],
    links: dict[str, Path] | None = None,
    gitlinks: tuple[str, ...] = (),
) -> None:
    """Commit ``files``, symbolic ``links`` and submodule ``gitlinks`` on top of ``main`` in ``remote``."""
    if not (work / ".git").exists():
        _call_git("clone", "--quiet", remote, work)
    for name, content in files.items():
        (work / name).parent.mkdir(parents=True, exist_ok=True)
        (work / name).write_text(content)
    for name, target in (links or {}).items():
        (work / name).symlink_to(target)
    _call_git("add", "--all", cwd=work)
    for name in gitlinks:
        _call_git("update-index", "--add", "--cacheinfo", f"160000,{'1' * 40},{name}", cwd=work)
    _call_git(
        "-c",
        "user.name=Seed",
        "-c",
        "user.email=seed@example.com",
        "commit",
        "--quiet",
        "-m",
        "seed",
        cwd=work,
    )
    _call_git("push", "--quiet", "origin", "HEAD:refs/heads/main", cwd=work)


@pytest.fixture
def remote(tmp_path) -> Path:
    """A bare repository with ``main``, holding ``MEMORY.md``. Bare so that pushing to ``main`` is allowed."""
    bare = tmp_path / "remote.git"
    _call_git("init", "--quiet", "--bare", "--initial-branch=main", bare)
    _seed(bare, tmp_path / "seed", {"MEMORY.md": INITIAL})
    return bare


@pytest.fixture
def remote_url(remote) -> str:
    # file://, not a plain path: git ignores --depth for a local path, so only a url gives a shallow checkout.
    return f"file://{remote}"


@pytest.fixture
def backend(remote_url) -> GitWorkspaceBackend:
    return GitWorkspaceBackend(remote_url)


def _use_git_wrapper(monkeypatch, directory: Path, body: str) -> None:
    """Make the backend run a shell script that does ``body`` and then becomes the real git."""
    wrapper = directory / "git-wrapper"
    wrapper.write_text(f'#!/bin/sh\n{body}\nexec {shutil.which("git")} "$@"\n')
    wrapper.chmod(0o755)
    monkeypatch.setattr(Git, "GIT_PYTHON_GIT_EXECUTABLE", str(wrapper))


def _add_pre_receive_hook(remote: Path, body: str) -> Path:
    hook = remote / "hooks" / "pre-receive"
    hook.write_text(f"#!/bin/sh\n{body}\n")
    hook.chmod(0o755)
    return hook


@contextlib.contextmanager
def _record_network_commands(backend: GitWorkspaceBackend, **replaced):
    """
    List the git commands with which ``backend`` talks to the remote, such as ``["push", "ls_remote"]``.

    A function given for a command runs in its place, and gets the real command to call.
    """
    real = GitWorkspaceBackend._run_network_git
    commands: list[str] = []

    def run(self, *args, **kwargs):
        def call():
            return real(self, *args, **kwargs)

        if self is not backend:
            return call()
        command = args[0].replace("-", "_")
        commands.append(command)
        return replaced[command](call) if command in replaced else call()

    with mock.patch.object(GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=run):
        yield commands


def _fail_with(error: BaseException):
    def fail(call):
        raise error

    return fail


def _assert_settled(backend: GitWorkspaceBackend, root: str, *, tip: str, remote_tip: str | None) -> None:
    """The checkout is kept, is at ``tip`` with nothing left over, and knows where the remote branch is."""
    assert backend._root == root
    assert _get_head(root) == tip
    assert _call_git("status", "--porcelain", "-uall", cwd=Path(root)) == ""
    assert (backend._tip, backend._remote_tip) == (tip, remote_tip)


def _get_tip(remote: Path, ref: str = "main") -> str:
    return _call_git("--git-dir", remote, "rev-parse", ref)


def _count_commits(remote: Path, ref: str = "main") -> int:
    return int(_call_git("--git-dir", remote, "rev-list", "--count", ref))


def _list_files_in_head(remote: Path, ref: str = "main") -> set[str]:
    return set(
        _call_git("--git-dir", remote, "diff-tree", "--no-commit-id", "--name-only", "-r", ref).splitlines()
    )


def _assert_last_commits(remote: Path, note: str, receipts: str) -> None:
    """The last commit holds only the receipts, and the one before it only the note."""
    assert _list_files_in_head(remote, "main~1") == {note}
    assert _list_files_in_head(remote) == {receipts}


def _start_from_merged_and_deleted_branch(
    remote: Path, remote_url: str, tmp_path: Path, *, squash: bool = False
) -> tuple[GitWorkspaceBackend, str]:
    """
    Return a backend, and its root, whose existing ``proposals`` was merged and deleted after the clone.

    ``proposals`` held ``MEMORY.md`` with "proposed"; the reviewer changed it to "reviewed" on ``main``.
    """
    first = GitWorkspaceBackend(remote_url, push_branch="proposals")
    first._write_bytes_sync(f"{first._ensure_checkout_sync()}/MEMORY.md", b"proposed\n")
    backend = GitWorkspaceBackend(remote_url, push_branch="proposals")
    root = backend._ensure_checkout_sync()
    assert backend._remote_tip == _get_tip(remote, "proposals")

    seed = tmp_path / "seed"
    identity = ("-c", "user.name=Reviewer", "-c", "user.email=reviewer@example.com")
    _call_git("fetch", "--quiet", "origin", cwd=seed)
    if squash:
        _call_git(*identity, "merge", "--quiet", "--squash", "origin/proposals", cwd=seed)
        _call_git(*identity, "commit", "--quiet", "-m", "squash", cwd=seed)
    else:
        _call_git(*identity, "merge", "--quiet", "--no-ff", "-m", "merge", "origin/proposals", cwd=seed)
    _seed(remote, seed, {"MEMORY.md": "reviewed\n"})
    _call_git("--git-dir", remote, "update-ref", "-d", "refs/heads/proposals")
    return backend, root


def _push_from_elsewhere(remote_url: str, name: str) -> None:
    """Add a file to ``main`` through a checkout of its own."""
    other = GitWorkspaceBackend(remote_url)
    other._write_bytes_sync(f"{other._ensure_checkout_sync()}/{name}", b"from elsewhere\n")


def _get_message(remote: Path, ref: str = "main") -> str:
    return _call_git("--git-dir", remote, "log", "-1", "--format=%B", ref)


def _show(remote: Path, path: str, ref: str = "main") -> str:
    return _call_git("--git-dir", remote, "show", f"{ref}:{path}")


def _get_head(root: str) -> str:
    return _call_git("rev-parse", "HEAD", cwd=Path(root))


def _build_task_instance(**overrides):
    values = {
        "dag_id": "memory_dag",
        "task_id": "remember",
        "run_id": "manual__2026-01-01T00:00:00+00:00",
        "map_index": -1,
        "try_number": 2,
    }
    return SimpleNamespace(**{**values, **overrides})


class TestGitWorkspaceBackendConformance(WorkspaceBackendSuite):
    @pytest.fixture
    def backend(self, remote_url):
        return GitWorkspaceBackend(remote_url)

    @pytest.fixture
    def has_real_posix_shell(self):
        return False


@requires_harness
@pytest.mark.anyio
class TestOneCommitPerWrite:
    async def test_a_write_is_one_commit_and_its_receipt_another(self, backend, remote):
        store = FileMemoryStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        before = _count_commits(remote)

        with mock.patch(CONTEXT, autospec=True, return_value={"ti": _build_task_instance()}):
            await store.write(
                "MEMORY.md",
                NOTE,
                expected_version=existing.version,
                operation=MemoryOperation("op-1", "fp-1"),
            )

        assert _count_commits(remote) == before + 2
        _assert_last_commits(remote, "MEMORY.md", _OPERATIONS_FILE)
        assert _show(remote, "MEMORY.md") == NOTE.strip()
        trailers = (
            "\n"
            "\n"
            "Airflow-Dag-Id: memory_dag\n"
            "Airflow-Task-Id: remember\n"
            "Airflow-Run-Id: manual__2026-01-01T00:00:00+00:00\n"
            "Airflow-Try-Number: 2"
        )
        assert _get_message(remote, "main~1") == f"Update agent memory: MEMORY.md{trailers}"
        assert _get_message(remote) == f"Record agent memory receipts{trailers}"
        assert (
            _call_git("--git-dir", remote, "log", "-2", "--format=%an <%ae> | %cn <%ce>").splitlines()
            == ["Airflow <airflow@localhost> | Airflow <airflow@localhost>"] * 2
        )

    async def test_the_commit_of_any_note_in_a_file_of_its_own_can_be_reverted(
        self, backend, remote, tmp_path
    ):
        store = FileMemoryStore(".", workspace=backend)
        for name in ("a", "b", "c"):
            await store.write(
                f"{name}.md", f"{name}\n", expected_version=None, operation=MemoryOperation(name, name)
            )
        receipts = _show(remote, _OPERATIONS_FILE)
        clone = tmp_path / "clone"
        _call_git("clone", "--quiet", remote, clone)
        identity = ("-c", "user.name=Reviewer", "-c", "user.email=reviewer@example.com")

        for name in ("a", "b", "c"):
            commit = _call_git("log", "--format=%H", "--", f"{name}.md", cwd=clone)
            _call_git(*identity, "revert", "--no-edit", commit, cwd=clone)
            assert not (clone / f"{name}.md").exists()

        assert (clone / _OPERATIONS_FILE).read_text() == receipts
        assert sorted(path.name for path in clone.iterdir()) == [".git", _OPERATIONS_FILE, "MEMORY.md"]

    async def test_a_refused_push_leaves_neither_of_the_two_commits(self, backend, remote):
        _add_pre_receive_hook(remote, "exit 1")
        root = await backend.working_dir()
        tip = _get_tip(remote)
        store = FileMemoryStore(".", workspace=backend)

        with pytest.raises(WorkspaceError, match="Could not push"):
            await store.write("a.md", NOTE, expected_version=None, operation=MemoryOperation("op-1", "fp-1"))

        assert _get_tip(remote) == tip
        assert _get_head(root) == tip
        assert not (Path(root) / "a.md").exists()

    @pytest.mark.parametrize("command", ["add", "commit"])
    async def test_a_failure_to_commit_the_receipt_leaves_no_commit_of_the_note(
        self, backend, remote, command
    ):
        root = await backend.working_dir()
        tip = _get_tip(remote)
        store = FileMemoryStore(".", workspace=backend)
        real = GitWorkspaceBackend._run_git
        heads = []

        def fail_for_the_receipt(self, *args, **kwargs):
            is_receipt = args[-1] == _OPERATIONS_FILE or args[-1].startswith("Record agent memory receipts")
            if command in args and is_receipt:
                heads.append(_get_head(root))
                raise git_module._GitFailure("index.lock exists")
            return real(self, *args, **kwargs)

        with mock.patch.object(
            GitWorkspaceBackend, "_run_git", autospec=True, side_effect=fail_for_the_receipt
        ):
            with pytest.raises(WorkspaceError, match="index.lock exists"):
                await store.write(
                    "a.md", NOTE, expected_version=None, operation=MemoryOperation("op-1", "fp-1")
                )

        assert len(heads) == 1
        assert heads[0] != tip, "the note was not committed yet, so there was nothing to take back"
        assert _get_head(root) == _get_tip(remote) == tip
        assert not (Path(root) / "a.md").exists()
        await backend.write_bytes(f"{root}/later.md", b"later\n")
        files = _call_git("--git-dir", remote, "ls-tree", "--name-only", "main").split()
        assert files == ["MEMORY.md", "later.md"]

    async def test_map_index_is_a_trailer_only_for_a_mapped_task(self, backend, remote):
        store = FileMemoryStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)

        with mock.patch(CONTEXT, autospec=True, return_value={"ti": _build_task_instance(map_index=3)}):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert (
            _call_git(
                "--git-dir", remote, "log", "-1", "--format=%(trailers:key=Airflow-Map-Index,valueonly)"
            )
            == "3"
        )

    async def test_there_are_no_trailers_outside_a_task(self, backend, remote):
        store = FileMemoryStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)

        with mock.patch(CONTEXT, autospec=True, side_effect=RuntimeError("no context")):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _get_message(remote) == "Update agent memory: MEMORY.md"

    async def test_a_run_id_cannot_forge_a_trailer(self, backend, remote):
        store = FileMemoryStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        ti = _build_task_instance(run_id="run\nAirflow-Dag-Id: forged\r\nAirflow-Task-Id: forged")

        with mock.patch(CONTEXT, autospec=True, return_value={"ti": ti}):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _call_git(
            "--git-dir", remote, "log", "-1", "--format=%(trailers:key=Airflow-Dag-Id,valueonly)"
        ) == ("memory_dag")
        assert _call_git(
            "--git-dir", remote, "log", "-1", "--format=%(trailers:key=Airflow-Task-Id,valueonly)"
        ) == ("remember")

    async def test_the_author_can_be_set(self, remote_url, remote):
        backend = GitWorkspaceBackend(
            remote_url, author_name="Agent Memory", author_email="memory@example.com"
        )
        store = FileMemoryStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)

        await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _call_git("--git-dir", remote, "log", "-1", "--format=%an <%ae> | %cn <%ce>") == (
            "Agent Memory <memory@example.com> | Agent Memory <memory@example.com>"
        )

    async def test_a_delete_is_a_commit_too(self, backend, remote):
        store = FileMemoryStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        before = _count_commits(remote)

        with mock.patch(CONTEXT, autospec=True, side_effect=RuntimeError("no context")):
            await store.delete("MEMORY.md", expected_version=existing.version)

        assert _count_commits(remote) == before + 1
        assert _get_message(remote) == "Delete agent memory: MEMORY.md"
        assert _call_git("--git-dir", remote, "ls-tree", "--name-only", "main") == ""

    async def test_a_delete_commits_its_receipt_with_the_removed_note(self, backend, remote):
        store = FileMemoryStore(".", workspace=backend)
        written = await store.write(
            "main/MEMORY.md", NOTE, expected_version=None, operation=MemoryOperation("op-1", "fp-1")
        )
        before = _count_commits(remote)

        await store.delete(
            "main/MEMORY.md", expected_version=written.version, operation=MemoryOperation("op-2", "fp-2")
        )

        assert _count_commits(remote) == before + 2
        _assert_last_commits(remote, "main/MEMORY.md", _OPERATIONS_FILE)
        assert [receipt["id"] for receipt in json.loads(_show(remote, _OPERATIONS_FILE))] == ["op-1", "op-2"]

    async def test_two_deletes_in_a_row_each_commit_their_receipt_with_the_removed_note(
        self, backend, remote
    ):
        store = FileMemoryStore(".", workspace=backend)
        first = await store.write(
            "main/a.md", NOTE, expected_version=None, operation=MemoryOperation("op-1", "fp-1")
        )
        second = await store.write(
            "main/b.md", NOTE, expected_version=None, operation=MemoryOperation("op-2", "fp-2")
        )

        await store.delete(
            "main/a.md", expected_version=first.version, operation=MemoryOperation("op-3", "fp-3")
        )
        _assert_last_commits(remote, "main/a.md", _OPERATIONS_FILE)
        await store.delete(
            "main/b.md", expected_version=second.version, operation=MemoryOperation("op-4", "fp-4")
        )

        _assert_last_commits(remote, "main/b.md", _OPERATIONS_FILE)
        assert [receipt["id"] for receipt in json.loads(_show(remote, _OPERATIONS_FILE))] == [
            "op-1",
            "op-2",
            "op-3",
            "op-4",
        ]

    async def test_a_receipt_stops_waiting_for_a_commit_once_it_is_pushed(self, backend, remote):
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/{_OPERATIONS_FILE}", b"[]")
        assert backend._receipt_paths == {_OPERATIONS_FILE}
        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        _assert_last_commits(remote, "note.md", _OPERATIONS_FILE)
        assert backend._receipt_paths == set()

    async def test_writing_the_same_content_again_makes_no_commit(self, backend, remote):
        store = FileMemoryStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        written = await store.write("MEMORY.md", NOTE, expected_version=existing.version)
        before = _count_commits(remote)

        await store.write("MEMORY.md", NOTE, expected_version=written.version)

        assert _count_commits(remote) == before

    async def test_make_dir_and_reads_make_no_commit_and_never_touch_the_network(self, backend, remote):
        before = _count_commits(remote)
        root = await backend.working_dir()

        with mock.patch.object(GitWorkspaceBackend, "_run_network_git", autospec=True) as network:
            await backend.make_dir(f"{root}/topics")
            await backend.read_bytes(f"{root}/MEMORY.md")
            await backend.list_dir(root)
            await backend.exists(f"{root}/MEMORY.md")

        network.assert_not_called()
        assert _count_commits(remote) == before

    async def test_a_receipt_alone_is_not_committed(self, backend, remote):
        before = _count_commits(remote)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/{_OPERATIONS_FILE}", b"[]")

        assert _count_commits(remote) == before


@requires_harness
@pytest.mark.anyio
class TestMemoryAcrossCheckouts:
    async def test_a_new_checkout_reads_what_the_first_one_wrote(self, remote_url):
        first = FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url))
        existing = await first.read("MEMORY.md", max_chars=1000)
        await first.write("MEMORY.md", NOTE, expected_version=existing.version)

        second = FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url))
        found = await second.read("MEMORY.md", max_chars=1000)

        assert found is not None
        assert found.content == NOTE
        assert await second.list_paths("", limit=10) == ["MEMORY.md"]

    async def test_a_write_pushed_before_the_journal_recorded_it_is_replayed(self, remote_url, remote):
        operation = MemoryOperation("op-1", "fp-1")
        first = FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url))
        existing = await first.read("MEMORY.md", max_chars=1000)
        await first.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)
        before = _count_commits(remote)

        second = FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url))
        replayed = await second.get_operation(operation)
        again = await second.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)

        assert replayed is not None
        assert replayed.replayed
        assert again.replayed
        assert _count_commits(remote) == before
        assert _show(remote, "MEMORY.md") == NOTE.strip()

    async def test_a_write_whose_push_never_happened_is_applied_again(self, remote_url, remote):
        operation = MemoryOperation("op-1", "fp-1")
        backend = GitWorkspaceBackend(remote_url)
        store = FileMemoryStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        tip = _get_tip(remote)
        real = GitWorkspaceBackend._run_network_git

        def fail_push(self, *args, **kwargs):
            if args[0] == "push":
                raise git_module._GitFailure("the network is down")
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=fail_push):
            with pytest.raises(WorkspaceError):
                await store.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)

        assert _get_tip(remote) == tip
        second = FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url))
        assert await second.get_operation(operation) is None
        applied = await second.write(
            "MEMORY.md", NOTE, expected_version=existing.version, operation=operation
        )
        assert not applied.replayed
        assert _count_commits(remote) == 3
        assert _show(remote, "MEMORY.md") == NOTE.strip()


def _build_writer_model(line: str):
    def model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if any(isinstance(part, ToolReturnPart) for message in messages for part in message.parts):
            return ModelResponse(parts=[TextPart("noted")])
        return ModelResponse(parts=[ToolCallPart("write_memory", {"content": line})])

    return model


def _get_tool_returns(result) -> list[ToolReturnPart]:
    return [
        part
        for message in result.all_messages()
        for part in message.parts
        if isinstance(part, ToolReturnPart)
    ]


@requires_harness
@pytest.mark.anyio
class TestRejectedPush:
    @pytest.mark.parametrize("push_branch", [None, "proposals"])
    async def test_a_push_that_is_not_a_fast_forward_follows_the_remote_and_conflicts(
        self, remote_url, remote, push_branch
    ):
        target = push_branch or "main"
        # Already there, and different from main: a checkout that followed the wrong one would show it.
        earlier = GitWorkspaceBackend(remote_url, push_branch="proposals")
        await earlier.write_bytes(f"{await earlier.working_dir()}/proposal.md", b"a proposal\n")
        first, second = (GitWorkspaceBackend(remote_url, push_branch=push_branch) for _ in range(2))
        store_first, store_second = (
            FileMemoryStore(".", workspace=first),
            FileMemoryStore(".", workspace=second),
        )
        root = await second.working_dir()
        existing = await store_first.read("MEMORY.md", max_chars=1000)
        await store_first.write("MEMORY.md", "from first\n", expected_version=existing.version)

        with pytest.raises(MemoryConflictError):
            await store_second.write("MEMORY.md", "from second\n", expected_version=existing.version)

        _assert_settled(second, root, tip=_get_tip(remote, target), remote_tip=_get_tip(remote, target))
        assert _show(remote, "MEMORY.md", target) == "from first"
        assert (Path(root) / "MEMORY.md").read_text() == "from first\n"
        assert (Path(root) / "proposal.md").exists() == (push_branch is not None)

    async def test_an_agent_applies_its_edit_again_on_top_of_the_other_writers(self, remote_url, remote):
        first, second = GitWorkspaceBackend(remote_url), GitWorkspaceBackend(remote_url)
        await second.working_dir()
        agent_first = Agent(
            FunctionModel(_build_writer_model("note from the first agent")),
            capabilities=[Memory(FileMemoryStore(".", workspace=first))],
        )
        agent_second = Agent(
            FunctionModel(_build_writer_model("note from the second agent")),
            capabilities=[Memory(FileMemoryStore(".", workspace=second))],
        )

        await agent_first.run("remember")
        result = await agent_second.run("remember")

        # The Memory capability keeps the notes of an agent in a directory named after it, "main" by default.
        content = _show(remote, "main/MEMORY.md")
        assert "note from the first agent" in content
        assert "note from the second agent" in content
        assert "<<<<<<<" not in content
        assert [part.outcome for part in _get_tool_returns(result)] == ["success"]
        # Both writers' receipts are on the remote, so either write is recognized in a new checkout.
        receipts = json.loads(_show(remote, _OPERATIONS_FILE))
        assert len({receipt["id"] for receipt in receipts}) == 2

    async def test_a_receipt_that_the_reset_removed_is_not_committed_with_the_next_write(
        self, remote_url, remote
    ):
        first, second = GitWorkspaceBackend(remote_url), GitWorkspaceBackend(remote_url)
        root = await second.working_dir()
        await first.write_bytes(f"{await first.working_dir()}/other.md", b"from first\n")
        await second.write_bytes(f"{root}/{_OPERATIONS_FILE}", b"[]")

        with pytest.raises(MemoryConflictError):
            await second.write_bytes(f"{root}/note.md", b"from second\n")

        # Only the rejected commit held the receipt, so the reset to the remote removed it.
        assert not (Path(root) / _OPERATIONS_FILE).exists()
        # Something other than the backend puts a file of that name back. It is not a receipt that
        # waits for a commit any more, so the next write does not take it along.
        (Path(root) / _OPERATIONS_FILE).write_text("[]")
        await second.write_bytes(f"{root}/note.md", b"from second\n")

        assert _list_files_in_head(remote) == {"note.md"}

    async def test_another_rejection_is_not_retried(self, remote_url, remote):
        hook = remote / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\necho 'pushes are closed' >&2\nexit 1\n")
        hook.chmod(hook.stat().st_mode | stat.S_IXUSR)
        backend = GitWorkspaceBackend(remote_url)
        store = FileMemoryStore(".", workspace=backend)
        root = await backend.working_dir()
        tip = _get_tip(remote)
        existing = await store.read("MEMORY.md", max_chars=1000)

        with pytest.raises(WorkspaceError) as caught:
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _get_tip(remote) == tip
        assert _get_head(root) == tip
        assert (Path(root) / "MEMORY.md").read_text() == INITIAL
        # The reason of the refusal is on git's stdout, and what the hook said is on its stderr.
        assert "[remote rejected] (pre-receive hook declined)" in str(caught.value)
        assert "pushes are closed" in str(caught.value)

    async def test_an_agent_sees_a_failed_tool_and_does_not_retry_sixteen_times(self, remote_url, remote):
        hook = remote / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(hook.stat().st_mode | stat.S_IXUSR)
        agent = Agent(
            FunctionModel(_build_writer_model("a note")),
            capabilities=[Memory(FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url)))],
        )
        real = GitWorkspaceBackend._run_network_git
        pushes = []

        def count_pushes(self, *args, **kwargs):
            if args[0] == "push":
                pushes.append(args)
            return real(self, *args, **kwargs)

        with mock.patch.object(
            GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=count_pushes
        ):
            result = await agent.run("remember")

        assert len(pushes) == 1
        assert [part.outcome for part in _get_tool_returns(result)] == ["failed"]

    async def test_a_network_failure_rolls_back_and_the_next_write_recovers(
        self, remote_url, remote, tmp_path
    ):
        backend = GitWorkspaceBackend(remote_url)
        store = FileMemoryStore(".", workspace=backend)
        root = await backend.working_dir()
        tip = _get_tip(remote)
        existing = await store.read("MEMORY.md", max_chars=1000)
        moved = tmp_path / "moved.git"
        remote.rename(moved)

        with pytest.raises(WorkspaceError):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _call_git("log", f"{tip}..HEAD", "--format=%H", cwd=Path(root)) == ""
        assert (Path(root) / "MEMORY.md").read_text() == INITIAL
        moved.rename(remote)
        await store.write("MEMORY.md", NOTE, expected_version=existing.version)
        assert _show(remote, "MEMORY.md") == NOTE.strip()

    async def test_a_cancelled_write_leaves_no_commit_that_was_not_pushed(self, remote_url, remote):
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()
        started, release = threading.Event(), threading.Event()
        real = GitWorkspaceBackend._run_network_git

        def hold_push(self, *args, **kwargs):
            if args[0] == "push":
                started.set()
                assert release.wait(60)
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=hold_push):
            async with anyio.create_task_group() as group:

                async def write():
                    await backend.write_bytes(f"{root}/topics.md", b"cancelled\n")

                group.start_soon(write)
                assert await anyio.to_thread.run_sync(started.wait, 60)
                group.cancel_scope.cancel()
            release.set()
            # The thread cannot be interrupted; wait for it to leave the process-wide lock.
            await AirflowToolset.run_blocking(lambda: None)

        assert _get_head(root) == _get_tip(remote)
        assert _show(remote, "topics.md") == "cancelled"


@pytest.mark.anyio
class TestCredentials:
    @requires_git_provider
    @mock.patch(
        "airflow.providers.git.hooks.git.GitHook",
        autospec=True,
        side_effect=AirflowNotFoundException(f"The conn_id `{CONN_ID}` isn't defined"),
    )
    async def test_a_missing_connection_is_named(self, _hook, remote_url, scratch):
        backend = GitWorkspaceBackend(remote_url, conn_id=CONN_ID)

        with pytest.raises(ValueError, match=f"Connection '{CONN_ID}' not found"):
            await backend.working_dir()

        assert list(scratch.iterdir()) == []

    async def test_an_error_that_is_not_a_git_failure_while_cloning_shows_only_its_type(self, scratch):
        backend = GitWorkspaceBackend("https://example.invalid/acme/memory.git")

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with mock.patch.object(
                GitWorkspaceBackend,
                "_create_checkout",
                autospec=True,
                side_effect=RuntimeError(f"401 for {SECRET}"),
            ):
                with pytest.raises(WorkspaceError) as caught:
                    await backend.working_dir()

        assert str(caught.value) == "Could not clone https://example.invalid/acme/memory.git: RuntimeError"
        assert caught.value.__cause__ is None
        assert caught.value.__context__ is None
        assert list(scratch.iterdir()) == []
        log.debug.assert_called_once()
        assert SECRET in str(log.debug.call_args.kwargs["exc_info"])

    async def test_a_subclass_of_value_error_while_cloning_shows_only_its_type(self, scratch):
        class RejectedValue(ValueError):
            """Stands for a validation error or an invalid url, whose text holds the rejected data."""

        backend = GitWorkspaceBackend("https://example.invalid/acme/memory.git")

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with mock.patch.object(
                GitWorkspaceBackend,
                "_create_checkout",
                autospec=True,
                side_effect=RejectedValue(f"input_value={SECRET}"),
            ):
                with pytest.raises(WorkspaceError) as caught:
                    await backend.working_dir()

        assert SECRET not in str(caught.value)
        assert str(caught.value) == "Could not clone https://example.invalid/acme/memory.git: RejectedValue"
        assert caught.value.__cause__ is None
        assert caught.value.__context__ is None
        assert list(scratch.iterdir()) == []
        log.debug.assert_called_once()

    async def test_a_configuration_error_while_cloning_stays_a_value_error(self, scratch):
        backend = GitWorkspaceBackend("https://example.invalid/acme/memory.git")

        with mock.patch.object(
            GitWorkspaceBackend, "_create_checkout", autospec=True, side_effect=ValueError("bad branch")
        ):
            with pytest.raises(ValueError, match="bad branch"):
                await backend.working_dir()

    async def test_the_token_of_the_provider_is_registered_for_masking(self, remote_url):
        backend = GitWorkspaceBackend(remote_url, conn_id=CONN_ID)

        @contextlib.contextmanager
        def configure_hook_env():
            yield

        # The installation token of a GitHub App is minted inside configure_hook_env.
        backend._hook = SimpleNamespace(
            repo_url=remote_url,
            auth_token=SECRET,
            env={"AIRFLOW_GIT_TOKEN": SECRET},
            configure_hook_env=configure_hook_env,
            uses_github_app_auth=False,
            github_app_token_exp=None,
        )

        with mock.patch.object(git_module, "mask_secret", autospec=True) as mask_secret:
            with backend._get_network_env() as env:
                assert env == {"AIRFLOW_GIT_TOKEN": SECRET}

        mask_secret.assert_called_once_with(SECRET)

    async def test_a_token_that_the_remote_repeats_in_a_refused_push_is_taken_out_of_the_message(
        self, remote_url, remote
    ):
        backend = GitWorkspaceBackend(remote_url, conn_id=CONN_ID)
        # What the Git provider's hook hands to git in the environment for an https url. A local
        # remote needs no credentials, so the hook of a real connection would hand over nothing here.
        backend._hook = SimpleNamespace(
            repo_url=remote_url,
            auth_token=SECRET,
            env={"AIRFLOW_GIT_TOKEN": SECRET},
            configure_hook_env=contextlib.nullcontext,
            uses_github_app_auth=False,
            github_app_token_exp=None,
        )
        root = await backend.working_dir()
        hook = remote / "hooks" / "pre-receive"
        hook.write_text('#!/bin/sh\necho "refused for $AIRFLOW_GIT_TOKEN" >&2\nexit 1\n')
        hook.chmod(hook.stat().st_mode | stat.S_IXUSR)

        with pytest.raises(WorkspaceError) as caught:
            await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert "refused for ***" in str(caught.value)
        assert SECRET not in str(caught.value)

    def test_the_token_and_the_provider_url_are_taken_out_of_a_message(self):
        backend = GitWorkspaceBackend("https://example.invalid/acme/memory.git", conn_id=CONN_ID)
        backend._hook = SimpleNamespace(
            auth_token=SECRET, repo_url=f"https://bot:{SECRET}@example.invalid/m.git"
        )

        text = backend._scrub(f"fatal: {SECRET} was refused for https://bot:{SECRET}@example.invalid/m.git")

        assert SECRET not in text
        assert "https://example.invalid/acme/memory.git" in text

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            pytest.param({"repo_url": "https://user:tok@host/repo.git"}, "credentials", id="user-and-token"),
            pytest.param({"repo_url": "https://user@host/repo.git"}, "credentials", id="user"),
            pytest.param(
                {"repo_url": "http://host/repo.git", "conn_id": "c"}, "plain http", id="http-with-connection"
            ),
            pytest.param({"repo_url": "https://host/repo.git?x=1"}, "query", id="query"),
            pytest.param({"repo_url": "https://host/repo.git#x"}, "fragment", id="fragment"),
            pytest.param({"repo_url": ""}, "must not be empty", id="empty-url"),
            pytest.param({"repo_url": "ssh://user:pw@host/repo.git"}, "credentials", id="ssh-password"),
            pytest.param({"repo_url": "git://user:pw@host/repo.git"}, "credentials", id="git-password"),
            pytest.param({"repo_url": "-oProxyCommand=x"}, "must not start with", id="option-as-url"),
            pytest.param(
                {"repo_url": "https://host/repo.git", "branch": ""}, "branch must not", id="empty-branch"
            ),
            pytest.param(
                {"repo_url": "https://host/repo.git", "branch": "-x"},
                "branch must not",
                id="option-as-branch",
            ),
            pytest.param(
                {"repo_url": "https://host/repo.git", "push_branch": ""},
                "push_branch must not",
                id="empty-push-branch",
            ),
        ],
    )
    def test_a_bad_argument_is_refused(self, kwargs, message):
        with pytest.raises(ValueError, match=message):
            GitWorkspaceBackend(**kwargs)


@pytest.mark.anyio
class TestPathRules:
    @pytest.mark.parametrize(
        "operation",
        ["read_bytes", "write_bytes", "stat", "list_dir", "make_dir", "remove", "exists", "realpath"],
    )
    @pytest.mark.parametrize(
        "template",
        [
            pytest.param("relative/file", id="relative"),
            pytest.param("/etc/passwd", id="outside"),
            pytest.param("{root}/../x", id="dot-dot"),
            pytest.param("{root}/.git/hooks/pre-commit", id="git-hook"),
            pytest.param("{root}/.GIT/config", id="git-upper-case"),
            pytest.param("{root}/a/.gitignore", id="nested-gitignore"),
            pytest.param("{root}/.gitattributes", id="gitattributes"),
            pytest.param("{root}/.gitmodules", id="gitmodules"),
        ],
    )
    async def test_a_path_outside_the_checkout_or_in_git_files_is_refused(
        self, backend, remote, operation, template
    ):
        root = await backend.working_dir()
        config = (Path(root) / ".git" / "config").read_text()
        before = _count_commits(remote)
        path = template.format(root=root)
        arguments = (path, b"data") if operation == "write_bytes" else (path,)

        with pytest.raises(ValueError, match=_REFUSED):
            await getattr(backend, operation)(*arguments)

        assert (Path(root) / ".git" / "config").read_text() == config
        assert not (Path(root) / "a").exists()
        assert not (Path(root) / ".gitignore").exists()
        assert _count_commits(remote) == before

    async def test_the_checkout_root_cannot_be_removed(self, backend):
        root = await backend.working_dir()

        for path in (root, os.path.dirname(root), "/"):
            with pytest.raises(ValueError, match="cannot be removed|is outside"):
                await backend.remove(path)

        assert await backend.exists(root)

    async def test_a_symbolic_link_out_of_the_checkout_is_not_followed(self, tmp_path, remote, remote_url):
        outside = tmp_path / "outside"
        outside.mkdir()
        (outside / "secret.txt").write_text("secret")
        _seed(remote, tmp_path / "seed", {}, links={"escape": outside})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()
        before = _count_commits(remote)

        with pytest.raises(ValueError, match="resolves outside"):
            await backend.write_bytes(f"{root}/escape/pwned.md", b"data")
        with pytest.raises(ValueError, match="resolves outside"):
            await backend.read_bytes(f"{root}/escape/secret.txt")
        with pytest.raises(ValueError, match="resolves outside"):
            await backend.list_dir(f"{root}/escape")

        assert not (outside / "pwned.md").exists()
        assert _count_commits(remote) == before

    async def test_a_symbolic_link_inside_the_checkout_is_written_through(self, tmp_path, remote, remote_url):
        _seed(remote, tmp_path / "seed", {"real.md": "old\n"}, links={"link.md": Path("real.md")})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/link.md", b"new\n")

        assert _show(remote, "real.md") == "new"
        assert _list_files_in_head(remote) == {"real.md"}

    async def test_the_git_directory_is_not_listed(self, backend):
        root = await backend.working_dir()

        names = [entry.name for entry in await backend.list_dir(root)]

        assert names == ["MEMORY.md"]

    @pytest.mark.parametrize("branch", ["a..b", "a b", "a~1", "ends.lock", "a[b"])
    async def test_an_invalid_branch_name_is_refused(self, remote_url, scratch, branch):
        with pytest.raises(ValueError, match="not a valid branch name"):
            await GitWorkspaceBackend(remote_url, branch=branch).working_dir()

        assert list(scratch.iterdir()) == []


@pytest.mark.anyio
class TestFilesThatAreNotNotes:
    async def test_a_listing_keeps_a_link_loop_and_a_dangling_link_as_plain_entries(
        self, tmp_path, remote, remote_url
    ):
        _seed(remote, tmp_path / "seed", {}, links={"loop": Path("loop"), "dangling": Path("nowhere")})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        entries = await backend.list_dir(root)

        assert [(entry.name, entry.is_dir, entry.size) for entry in entries] == [
            ("MEMORY.md", False, len(INITIAL)),
            ("dangling", False, None),
            ("loop", False, None),
        ]
        with pytest.raises(FileNotFoundError):
            await backend.stat(f"{root}/dangling")

    async def test_reading_a_fifo_fails_at_once_and_does_not_wait_for_a_writer(self, backend):
        root = await backend.working_dir()
        fifo = f"{root}/fifo"
        os.mkfifo(fifo)
        try:
            # Opened without O_NONBLOCK, the read would wait in a worker thread, holding the lock of
            # run_blocking, for a writer that never comes. The limit only turns that hang into a failure.
            with anyio.fail_after(10):
                with pytest.raises(OSError, match="not a regular file"):
                    await backend.read_bytes(fifo)
        finally:
            # Lets a thread that is still waiting to open the fifo go, then waits for it to leave the lock.
            with contextlib.suppress(OSError):
                os.close(os.open(fifo, os.O_WRONLY | os.O_NONBLOCK))
            await AirflowToolset.run_blocking(lambda: None)


@pytest.mark.anyio
class TestRepositoryHooks:
    async def test_no_hook_of_the_checkout_runs(self, backend, remote, tmp_path):
        root = await backend.working_dir()
        marker = tmp_path / "hook-ran"
        hooks = Path(root) / ".git" / "hooks"
        hooks.mkdir(exist_ok=True)
        for name in ("pre-commit", "commit-msg", "post-commit", "pre-push", "reference-transaction"):
            hook = hooks / name
            hook.write_text(f"#!/bin/sh\ntouch {marker}\n")
            hook.chmod(hook.stat().st_mode | stat.S_IXUSR)

        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert _show(remote, "note.md") == "a note"
        assert not marker.exists()


@pytest.mark.anyio
class TestLiteralPathspecs:
    async def test_a_name_that_looks_like_a_wildcard_commits_only_that_file(
        self, tmp_path, remote, remote_url
    ):
        _seed(remote, tmp_path / "seed", {"1": "one\n"})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()
        (Path(root) / "1").write_text("changed outside the backend\n")

        await backend.write_bytes(f"{root}/[1]", b"bracket\n")

        assert _list_files_in_head(remote) == {"[1]"}
        assert _show(remote, "1") == "one"
        assert _call_git("status", "--porcelain", cwd=Path(root)) == "M 1"


@pytest.mark.anyio
class TestBranches:
    async def test_a_missing_branch_is_not_created(self, remote_url, remote, scratch):
        refs = _call_git("--git-dir", remote, "for-each-ref")

        with pytest.raises(ValueError, match="does not exist"):
            await GitWorkspaceBackend(remote_url, branch="missing-branch").working_dir()

        assert _call_git("--git-dir", remote, "for-each-ref") == refs
        assert list(scratch.iterdir()) == []

    async def test_an_empty_repository_is_refused(self, tmp_path):
        empty = tmp_path / "empty.git"
        _call_git("init", "--quiet", "--bare", "--initial-branch=main", empty)

        with pytest.raises(ValueError, match="does not exist"):
            await GitWorkspaceBackend(f"file://{empty}").working_dir()

        assert _call_git("--git-dir", empty, "for-each-ref") == ""

    async def test_the_checkout_is_shallow(self, backend):
        root = await backend.working_dir()

        assert _call_git("rev-parse", "--is-shallow-repository", cwd=Path(root)) == "true"

    async def test_a_push_branch_is_created_from_the_branch_and_leaves_it_alone(self, remote_url, remote):
        main_tip = _get_tip(remote)
        backend = GitWorkspaceBackend(remote_url, push_branch="agent-memory-proposals")
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/proposal.md", b"a proposal\n")

        assert _get_tip(remote) == main_tip
        assert _get_tip(remote, "agent-memory-proposals~1") == main_tip
        assert _show(remote, "proposal.md", "agent-memory-proposals") == "a proposal"

    async def test_a_checkout_starts_from_the_push_branch_when_it_exists(self, remote_url):
        first = GitWorkspaceBackend(remote_url, push_branch="agent-memory-proposals")
        await first.write_bytes(f"{await first.working_dir()}/proposal.md", b"a proposal\n")

        continuing = GitWorkspaceBackend(remote_url, push_branch="agent-memory-proposals")
        reading_main = GitWorkspaceBackend(remote_url)

        assert await continuing.exists(f"{await continuing.working_dir()}/proposal.md")
        assert not await reading_main.exists(f"{await reading_main.working_dir()}/proposal.md")


def _can_choose_object_format(directory: Path) -> bool:
    made = subprocess.run(
        ["git", "init", "--quiet", "--bare", "--object-format=sha256", directory / "probe.git"],
        capture_output=True,
        check=False,
    )
    return made.returncode == 0


@pytest.mark.anyio
class TestObjectFormat:
    @pytest.mark.parametrize(
        ("remote_format", "worker_default"),
        [
            pytest.param("sha256", "sha1", id="sha256-remote"),
            pytest.param("sha1", "sha256", id="sha1-remote-and-a-sha256-worker"),
        ],
    )
    async def test_the_checkout_uses_the_format_of_the_remote(
        self, tmp_path, monkeypatch, remote_format, worker_default
    ):
        if not _can_choose_object_format(tmp_path):
            pytest.skip("this git cannot create a SHA-256 repository")
        bare, seed = tmp_path / "remote.git", tmp_path / "seed"
        option = f"--object-format={remote_format}"
        _call_git("init", "--quiet", "--bare", "--initial-branch=main", option, bare)
        _call_git("init", "--quiet", "--initial-branch=main", option, seed)
        _call_git("remote", "add", "origin", bare, cwd=seed)
        _seed(bare, seed, {"MEMORY.md": INITIAL})
        monkeypatch.setenv("GIT_DEFAULT_HASH", worker_default)
        backend = GitWorkspaceBackend(f"file://{bare}")
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert _call_git("rev-parse", "--show-object-format", cwd=Path(root)) == remote_format
        again = GitWorkspaceBackend(f"file://{bare}")
        assert await again.read_bytes(f"{await again.working_dir()}/note.md") == b"a note\n"


@pytest.mark.anyio
class TestTheWorkingDirectoryOfTheWorker:
    async def test_the_settings_of_a_repository_there_are_not_used(self, remote_url, tmp_path, monkeypatch):
        elsewhere = tmp_path / "elsewhere"
        _call_git("init", "--quiet", elsewhere)
        _call_git("config", "url.file:///nonexistent/.insteadOf", remote_url, cwd=elsewhere)
        monkeypatch.chdir(elsewhere)
        backend = GitWorkspaceBackend(remote_url)

        assert await backend.exists(f"{await backend.working_dir()}/MEMORY.md")


class TestConstruction:
    @requires_git_provider
    def test_building_one_does_no_io(self, remote_url):
        with (
            mock.patch("git.Repo", autospec=True) as repo,
            mock.patch("airflow.providers.git.hooks.git.GitHook", autospec=True) as hook,
            mock.patch("tempfile.mkdtemp", autospec=True) as mkdtemp,
        ):
            GitWorkspaceBackend(remote_url, push_branch="proposals", conn_id="git_default")

        repo.assert_not_called()
        hook.assert_not_called()
        mkdtemp.assert_not_called()

    def test_ref_and_repr(self):
        backend = GitWorkspaceBackend(
            "https://github.com/acme/memory.git", branch="main", conn_id="git_default"
        )

        assert backend.ref == WorkspaceRef(
            provider="airflow-git", id="https://github.com/acme/memory.git#main"
        )
        assert (
            repr(backend)
            == "GitWorkspaceBackend('https://github.com/acme/memory.git', branch='main', conn_id='git_default')"
        )
        assert repr(GitWorkspaceBackend("https://github.com/acme/memory.git", push_branch="p")) == (
            "GitWorkspaceBackend('https://github.com/acme/memory.git', branch='main', push_branch='p')"
        )

    def test_survives_copy_and_pickle(self):
        backend = GitWorkspaceBackend(
            "https://github.com/acme/memory.git",
            push_branch="p",
            conn_id="git_default",
            author_name="Agent Memory",
            author_email="memory@example.com",
        )

        for clone in (copy.deepcopy(backend), pickle.loads(pickle.dumps(backend))):
            assert clone.__getstate__() == backend.__getstate__()
            assert repr(clone) == repr(backend)
            assert clone.ref == backend.ref

    @requires_harness
    def test_agent_operator_with_memory_can_be_deep_copied(self):
        backend = GitWorkspaceBackend("https://github.com/acme/memory.git", conn_id="git_default")
        operator = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            capabilities=[Memory(FileMemoryStore(".", workspace=backend))],
        )

        assert copy.deepcopy(operator).task_id == "t"


@pytest.mark.anyio
class TestCheckoutLifetime:
    async def test_a_copy_has_no_checkout_and_does_not_remove_the_original(self, backend, scratch):
        root = await backend.working_dir()
        assert len(list(scratch.iterdir())) == 1

        clone = copy.deepcopy(backend)
        assert len(list(scratch.iterdir())) == 1
        del clone
        gc.collect()

        assert len(list(scratch.iterdir())) == 1
        await backend.write_bytes(f"{root}/note.md", b"still works\n")

    # The next two tests make the checkout without run_blocking: its worker thread can hold the backend
    # for a moment after the await returns, and gc.collect() would then not collect it.

    def test_a_copy_makes_a_checkout_of_its_own(self, backend, scratch):
        backend._ensure_checkout_sync()
        clone = pickle.loads(pickle.dumps(backend))

        clone._ensure_checkout_sync()
        assert len(list(scratch.iterdir())) == 2
        del clone
        gc.collect()

        assert len(list(scratch.iterdir())) == 1

    def test_the_checkout_is_removed_when_the_backend_is_collected(self, remote_url, scratch):
        backend = GitWorkspaceBackend(remote_url)
        backend._ensure_checkout_sync()
        assert len(list(scratch.iterdir())) == 1

        del backend
        gc.collect()

        assert list(scratch.iterdir()) == []

    def test_the_checkout_is_removed_when_a_forked_task_process_exits(self, remote_url, scratch, tmp_path):
        report = tmp_path / "report"
        # The order of a Celery worker: the parent has used weakref.finalize, and the task process it
        # forks clears the exit hooks it inherited before it runs the task.
        script = f"""
import atexit, os, sys, tempfile, weakref
from pathlib import Path
from airflow.providers.common.ai.workspaces.git import GitWorkspaceBackend

class Parent: ...
parent = Parent()
weakref.finalize(parent, lambda: None)
pid = os.fork()
if pid == 0:
    status = 1
    try:
        atexit._clear()
        tempfile.tempdir = {str(scratch)!r}
        backend = GitWorkspaceBackend({remote_url!r})
        Path({str(report)!r}).write_text(backend._ensure_checkout_sync())
        atexit._run_exitfuncs()
        status = 0
    finally:
        os._exit(status)
sys.exit(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))
"""

        subprocess.run([sys.executable, "-c", script], check=True, timeout=120)

        assert Path(report.read_text()).parent.parent == Path(os.path.realpath(scratch))
        assert list(scratch.iterdir()) == []

    def test_the_checkout_stays_when_a_process_forked_from_its_owner_exits(self, remote_url, scratch):
        script = f"""
import os, sys, tempfile
from airflow.providers.common.ai.workspaces.git import GitWorkspaceBackend

tempfile.tempdir = {str(scratch)!r}
backend = GitWorkspaceBackend({remote_url!r})
root = backend._ensure_checkout_sync()
pid = os.fork()
if pid == 0:
    sys.exit(0)
assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0
assert os.path.exists(root), "the forked process removed the checkout"
"""

        subprocess.run([sys.executable, "-c", script], check=True, timeout=120)

        assert list(scratch.iterdir()) == []

    def test_a_checkout_that_is_made_again_keeps_its_path(self, remote_url, scratch):
        # Not the ``backend`` fixture: pytest keeps a reference to it, so it is not collected.
        backend = GitWorkspaceBackend(remote_url)
        root = backend._ensure_checkout_sync()

        backend._discard_checkout()

        assert backend._read_bytes_sync(f"{root}/MEMORY.md") == INITIAL.encode()
        del backend
        gc.collect()
        assert list(scratch.iterdir()) == []

    def test_a_path_that_someone_else_took_is_not_used_again(self, backend):
        root = Path(backend._ensure_checkout_sync())
        backend._discard_checkout()
        root.parent.mkdir()

        new_root = Path(backend._ensure_checkout_sync())

        assert new_root.parent != root.parent
        assert list(root.parent.iterdir()) == []

    def test_a_dropped_checkout_leaves_no_exit_hook(self, backend, scratch):
        with mock.patch.object(git_module, "atexit", autospec=True) as exit_hooks:
            backend._ensure_checkout_sync()
            finalizer = backend._finalizer
            exit_hooks.register.assert_called_once_with(finalizer)

            backend._discard_checkout()

        exit_hooks.unregister.assert_called_once_with(finalizer)
        assert list(scratch.iterdir()) == []


@requires_harness
class TestHarnessContract:
    def test_the_receipt_file_name_is_the_one_the_harness_uses(self):
        # The backend commits FileMemoryStore's receipts with the file they describe. If the harness renames its
        # sidecar file, update _OPERATIONS_FILE in workspaces/git.py.
        assert _OPERATIONS_FILE == _OPERATIONS_NAME

    @pytest.mark.anyio
    async def test_the_receipts_have_the_format_that_the_backend_marks_as_done(self, backend, remote):
        # If the harness changes the format, update _mark_receipt_done in workspaces/git.py.
        store = FileMemoryStore(".", workspace=backend)

        written = await store.write(
            "a.md", NOTE, expected_version=None, operation=MemoryOperation("op-1", "f")
        )
        root = await backend.working_dir()
        assert _get_done_by_operation(remote) == {"op-1": True}
        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""
        await store.delete("a.md", expected_version=written.version, operation=MemoryOperation("op-2", "f"))

        assert _get_done_by_operation(remote) == {"op-1": True, "op-2": True}
        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""


def _is_hooks_path_configured(root: str) -> bool:
    found = subprocess.run(
        ["git", "config", "--get", "core.hooksPath"], cwd=root, capture_output=True, text=True, check=False
    )
    return found.returncode == 0


def _read_hook_pid(pid_file: Path) -> int | None:
    return int(pid_file.read_text()) if pid_file.exists() and pid_file.read_text().strip() else None


def _is_running(pid: int) -> bool:
    # A killed process whose parent has not reaped it still exists, as a zombie, and is not running.
    return psutil.pid_exists(pid) and psutil.Process(pid).status() != psutil.STATUS_ZOMBIE


def _wait_until_gone(pid: int) -> bool:
    for _ in range(50):
        if not _is_running(pid):
            return True
        time.sleep(0.1)
    return False


def _kill(pid: int) -> None:
    with contextlib.suppress(psutil.NoSuchProcess):
        psutil.Process(pid).kill()


def _get_receipt_prefix(directory: str) -> str:
    return "" if directory == "." else f"{directory}/"


def _get_done_by_operation(remote: Path) -> dict[str, bool]:
    return {receipt["id"]: receipt["done"] for receipt in json.loads(_show(remote, _OPERATIONS_FILE))}


async def _append(store: FileMemoryStore, path: str, line: str, operation: MemoryOperation):
    """Add ``line`` to a note as ``Memory`` does, which first looks whether the operation is done."""
    done = await store.get_operation(operation)
    if done is not None:
        return done
    current = await store.read(path, max_chars=10_000)
    return await store.write(
        path,
        (current.content if current else "") + line,
        expected_version=current.version if current else None,
        operation=operation,
    )


def _build_receipt(**changed) -> dict:
    """The receipt of a write of ``NOTE`` to ``notes/a.md`` by a store in ``memory``."""
    return {
        "id": "op-1",
        "fingerprint": "fp-1",
        "kind": "write",
        "path": "notes/a.md",
        "expected": None,
        "version": hashlib.sha256(NOTE.encode()).hexdigest(),
        "existed": False,
        "done": False,
        **changed,
    }


class TestAReceiptIsPushedAsDone:
    """The receipt of a write says ``done`` on the remote, and no other receipt does."""

    RECEIPTS = f"memory/{_OPERATIONS_FILE}"

    @pytest.mark.parametrize(
        ("changed", "is_marked"),
        [
            pytest.param({}, True, id="this-write"),
            pytest.param({"done": True}, False, id="done-already"),
            pytest.param({"kind": "delete"}, False, id="other-kind"),
            pytest.param({"version": "0" * 64}, False, id="other-content"),
            pytest.param({"path": "notes/b.md"}, False, id="other-path"),
        ],
    )
    def test_only_the_receipt_of_this_write_is_marked(self, backend, remote, changed, is_marked):
        root = backend._ensure_checkout_sync()
        receipts = [_build_receipt(**changed)]
        # Not the format of the harness, so that writing the file again would show.
        before = json.dumps(receipts, indent=2)
        backend._write_bytes_sync(f"{root}/{self.RECEIPTS}", before.encode())

        backend._write_bytes_sync(f"{root}/memory/notes/a.md", NOTE.encode())

        expected = json.dumps([_build_receipt(done=True)]) if is_marked else before
        assert _show(remote, self.RECEIPTS) == expected
        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""

    @pytest.mark.parametrize(
        ("changed", "is_marked"),
        [
            pytest.param({"kind": "delete", "version": None}, True, id="this-delete"),
            pytest.param({"kind": "write", "version": None}, False, id="other-kind"),
            pytest.param({"kind": "delete"}, False, id="other-content"),
        ],
    )
    def test_only_the_receipt_of_this_delete_is_marked(self, backend, remote, changed, is_marked):
        root = backend._ensure_checkout_sync()
        backend._write_bytes_sync(f"{root}/memory/notes/a.md", NOTE.encode())
        backend._write_bytes_sync(f"{root}/{self.RECEIPTS}", json.dumps([_build_receipt(**changed)]).encode())

        backend._remove_sync(f"{root}/memory/notes/a.md")

        assert json.loads(_show(remote, self.RECEIPTS))[0]["done"] is is_marked

    @pytest.mark.parametrize(
        "content",
        [
            pytest.param("{not json", id="not-json"),
            pytest.param('{"done": false}', id="not-a-list"),
            pytest.param('["a", 1]', id="not-objects"),
            pytest.param('[{"state": "pending"}]', id="other-fields"),
            pytest.param(json.dumps([_build_receipt(path=None)]), id="path-is-not-text"),
        ],
    )
    def test_receipts_in_an_unknown_format_are_pushed_as_they_are(self, backend, remote, content):
        root = backend._ensure_checkout_sync()
        backend._write_bytes_sync(f"{root}/{self.RECEIPTS}", content.encode())

        backend._write_bytes_sync(f"{root}/memory/notes/a.md", NOTE.encode())

        assert _show(remote, self.RECEIPTS) == content
        assert _show(remote, "memory/notes/a.md") == NOTE.strip()

    def test_a_receipt_that_cannot_be_marked_fails_the_write(self, backend, remote):
        root = backend._ensure_checkout_sync()
        tip = _get_tip(remote)
        backend._write_bytes_sync(f"{root}/{self.RECEIPTS}", json.dumps([_build_receipt()]).encode())

        def refuse_the_receipts(source, target):
            if target.endswith(_OPERATIONS_FILE):
                raise OSError("No space left on device")
            os.replace(source, target)

        with _patch_os_of_the_backend(replace=refuse_the_receipts):
            with pytest.raises(WorkspaceError, match="OSError"):
                backend._write_bytes_sync(f"{root}/memory/notes/a.md", NOTE.encode())

        assert _get_head(root) == _get_tip(remote) == tip
        assert not (Path(root) / "memory/notes/a.md").exists()

    @requires_harness
    @pytest.mark.anyio
    @pytest.mark.parametrize("change", ["edit", "revert"])
    async def test_a_retry_keeps_what_someone_changed_in_git(self, remote, remote_url, tmp_path, change):
        operation = MemoryOperation("op-1", "fp-1")
        await _append(
            FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url)), "MEMORY.md", NOTE, operation
        )
        clone = tmp_path / "clone"
        _call_git("clone", "--quiet", remote, clone)
        identity = ("-c", "user.name=Reviewer", "-c", "user.email=reviewer@example.com")
        if change == "edit":
            _seed(remote, clone, {"MEMORY.md": f"{INITIAL}{NOTE}Checked by a person.\n"})
        else:
            _call_git(*identity, "revert", "--no-edit", "HEAD~1", cwd=clone)
            _call_git("push", "--quiet", "origin", "HEAD:main", cwd=clone)
        changed = _get_tip(remote)

        again = await _append(
            FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url)), "MEMORY.md", NOTE, operation
        )

        assert again.replayed
        assert _get_tip(remote) == changed
        expected = f"{INITIAL}{NOTE}Checked by a person." if change == "edit" else INITIAL.strip()
        assert _show(remote, "MEMORY.md") == expected

    @requires_harness
    @pytest.mark.anyio
    async def test_a_retried_delete_keeps_a_file_that_someone_made_again(self, remote, remote_url, tmp_path):
        operation = MemoryOperation("op-1", "fp-1")
        store = FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url))
        existing = await store.read("MEMORY.md", max_chars=1000)
        await store.delete("MEMORY.md", expected_version=existing.version, operation=operation)
        clone = tmp_path / "clone"
        _call_git("clone", "--quiet", remote, clone)
        _seed(remote, clone, {"MEMORY.md": "Made again.\n"})

        again = await FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url)).get_operation(operation)

        assert again is not None
        assert again.replayed

    @requires_harness
    @pytest.mark.anyio
    async def test_the_receipt_of_a_write_that_failed_before_is_not_marked(self, backend, remote):
        store = FileMemoryStore(".", workspace=backend)
        await backend.working_dir()

        def refuse_the_bad_note(source, target):
            if target.endswith("bad.md"):
                raise OSError("No space left on device")
            os.replace(source, target)

        with _patch_os_of_the_backend(replace=refuse_the_bad_note):
            with pytest.raises(OSError, match="No space left"):
                await _append(store, "bad.md", NOTE, MemoryOperation("bad", "fp"))
        await _append(store, "good.md", NOTE, MemoryOperation("good", "fp"))

        assert _get_done_by_operation(remote) == {"bad": False, "good": True}

    @requires_harness
    @pytest.mark.anyio
    async def test_a_write_that_was_rolled_back_is_applied_when_it_is_retried(self, backend, remote):
        operation = MemoryOperation("op-1", "fp-1")
        store = FileMemoryStore(".", workspace=backend)
        root = await backend.working_dir()
        real = GitWorkspaceBackend._run_git
        done = []

        def fail_to_stage_the_receipts(self, *args, **kwargs):
            if args[0] == "add" and args[-1] == _OPERATIONS_FILE:
                done.extend(json.loads((Path(root) / _OPERATIONS_FILE).read_text()))
                raise git_module._GitFailure("index.lock exists")
            return real(self, *args, **kwargs)

        with mock.patch.object(
            GitWorkspaceBackend, "_run_git", autospec=True, side_effect=fail_to_stage_the_receipts
        ):
            with pytest.raises(WorkspaceError, match="index.lock exists"):
                await _append(store, "a.md", NOTE, operation)

        assert [receipt["done"] for receipt in done] == [True]
        assert not (Path(root) / _OPERATIONS_FILE).exists()
        again = await _append(store, "a.md", NOTE, operation)
        assert not again.replayed
        assert _show(remote, "a.md") == NOTE.strip()


@requires_harness
@pytest.mark.anyio
class TestReceiptsInNestedDirectories:
    """FileMemoryStore keeps its receipts in its own directory, while Memory puts the notes in a subdirectory."""

    @pytest.mark.parametrize("directory", [".", "memory"])
    async def test_the_receipt_is_committed_with_a_note_in_a_subdirectory(
        self, remote_url, remote, directory
    ):
        store = FileMemoryStore(directory, workspace=GitWorkspaceBackend(remote_url))
        prefix = _get_receipt_prefix(directory)

        await store.write(
            "main/MEMORY.md", NOTE, expected_version=None, operation=MemoryOperation("op-1", "fp-1")
        )

        _assert_last_commits(remote, f"{prefix}main/MEMORY.md", f"{prefix}{_OPERATIONS_FILE}")

    @pytest.mark.parametrize("directory", [".", "memory"])
    async def test_a_write_in_a_subdirectory_is_replayed_in_a_new_checkout(
        self, remote_url, remote, directory
    ):
        operation = MemoryOperation("op-1", "fp-1")
        first = FileMemoryStore(directory, workspace=GitWorkspaceBackend(remote_url))
        await first.write("main/MEMORY.md", NOTE, expected_version=None, operation=operation)
        before = _count_commits(remote)

        second = FileMemoryStore(directory, workspace=GitWorkspaceBackend(remote_url))
        replayed = await second.get_operation(operation)
        again = await second.write("main/MEMORY.md", NOTE, expected_version=None, operation=operation)

        assert replayed is not None
        assert replayed.replayed
        assert again.replayed
        assert _count_commits(remote) == before
        assert _show(remote, f"{_get_receipt_prefix(directory)}main/MEMORY.md") == NOTE.strip()

    async def test_a_delete_in_a_subdirectory_is_committed_with_the_receipt(self, remote_url, remote):
        store = FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url))
        written = await store.write(
            "main/MEMORY.md", NOTE, expected_version=None, operation=MemoryOperation("op-1", "fp-1")
        )

        await store.delete(
            "main/MEMORY.md", expected_version=written.version, operation=MemoryOperation("op-2", "fp-2")
        )

        _assert_last_commits(remote, "main/MEMORY.md", _OPERATIONS_FILE)
        assert _get_message(remote, "main~1").startswith("Delete agent memory: main/MEMORY.md")

    async def test_an_agent_with_memory_commits_its_receipt(self, remote_url, remote):
        agent = Agent(
            FunctionModel(_build_writer_model("a note from the agent")),
            capabilities=[Memory(FileMemoryStore(".", workspace=GitWorkspaceBackend(remote_url)))],
        )

        await agent.run("remember")

        _assert_last_commits(remote, "main/MEMORY.md", _OPERATIONS_FILE)


@pytest.mark.anyio
class TestAFailedWriteLeavesNothingBehind:
    async def _assert_clean_and_next_write_is_alone(self, backend, remote, root, failed: str, next_name: str):
        assert _get_head(root) == _get_tip(remote)
        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""
        assert not await backend.exists(f"{root}/{failed}")
        before = _count_commits(remote)

        await backend.write_bytes(f"{root}/{next_name}", b"fine\n")

        assert _count_commits(remote) == before + 1
        assert _list_files_in_head(remote) == {next_name}
        assert _call_git("--git-dir", remote, "ls-tree", "-r", "--name-only", "main").split() == sorted(
            ["MEMORY.md", next_name]
        )

    async def test_an_error_while_building_the_commit_message(self, backend, remote):
        root = await backend.working_dir()

        with mock.patch.object(
            GitWorkspaceBackend, "_build_commit_message", autospec=True, side_effect=KeyError("ti")
        ):
            with pytest.raises(WorkspaceError, match="KeyError"):
                await backend.write_bytes(f"{root}/a.md", b"lost\n")

        await self._assert_clean_and_next_write_is_alone(backend, remote, root, "a.md", "b.md")

    async def test_an_error_other_than_a_git_failure_while_pushing(self, backend, remote):
        root = await backend.working_dir()
        real = GitWorkspaceBackend._run_network_git

        def fail_push(self, *args, **kwargs):
            if args[0] == "push":
                raise RuntimeError("GithubException: 502")
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=fail_push):
            with pytest.raises(WorkspaceError, match="RuntimeError") as caught:
                await backend.write_bytes(f"{root}/a.md", b"lost\n")

        assert "GithubException" not in str(caught.value)
        assert caught.value.__cause__ is None
        assert caught.value.__context__ is None
        await self._assert_clean_and_next_write_is_alone(backend, remote, root, "a.md", "b.md")

    def test_an_interrupt_while_pushing_rolls_back_and_is_raised_unchanged(self, backend, remote):
        root = backend._ensure_checkout_sync()
        real = GitWorkspaceBackend._run_network_git

        def interrupt(self, *args, **kwargs):
            if args[0] == "push":
                raise KeyboardInterrupt
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=interrupt):
            with pytest.raises(KeyboardInterrupt):
                backend._write_bytes_sync(f"{root}/a.md", b"lost\n")

        assert _get_head(root) == _get_tip(remote)
        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""
        assert not (Path(root) / "a.md").exists()

    async def test_a_file_git_refuses_to_stage_is_not_left_visible(self, tmp_path, remote, remote_url):
        _seed(remote, tmp_path / "seed", {}, gitlinks=("sub",))
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        with pytest.raises(WorkspaceError):
            await backend.write_bytes(f"{root}/sub/note.md", b"hi\n")

        assert not await backend.exists(f"{root}/sub/note.md")
        assert _call_git("status", "--porcelain", "-uall", cwd=Path(root)) == ""
        assert _get_head(root) == _get_tip(remote)

    @pytest.fixture
    def tree(self, tmp_path, remote, remote_url) -> GitWorkspaceBackend:
        _seed(
            remote,
            tmp_path / "seed",
            {"d/a1.md": "one\n", "d/a2.md": "two\n", "d/sub/z.md": "zed\n"},
        )
        return GitWorkspaceBackend(remote_url)

    async def _assert_tree_is_whole_and_next_write_works(self, backend, remote, root):
        assert _call_git("status", "--porcelain", "-uall", cwd=Path(root)) == ""
        assert _get_head(root) == _get_tip(remote)
        for name, content in (("d/a1.md", "one\n"), ("d/a2.md", "two\n"), ("d/sub/z.md", "zed\n")):
            assert (Path(root) / name).read_text() == content
        before = _count_commits(remote)

        await backend.write_bytes(f"{root}/MEMORY.md", INITIAL.encode())
        await backend.write_bytes(f"{root}/next.md", b"fine\n")

        assert _count_commits(remote) == before + 1
        assert _list_files_in_head(remote) == {"next.md"}

    async def test_a_delete_that_fails_part_way_is_rolled_back_and_reported(self, tree, remote):
        root = await tree.working_dir()

        def remove_one_then_fail(target, *args, **kwargs):
            os.unlink(f"{target}/a1.md")
            raise PermissionError(13, f"Permission denied: {SECRET}")

        replacement = mock.create_autospec(shutil.rmtree, side_effect=remove_one_then_fail)
        with mock.patch.object(git_module, "shutil", _ModuleWith(git_module.shutil, rmtree=replacement)):
            with pytest.raises(WorkspaceError, match="Could not remove 'd': PermissionError$") as caught:
                await tree.remove(f"{root}/d")

        assert SECRET not in str(caught.value)
        assert caught.value.__cause__ is None
        assert caught.value.__context__ is None
        await self._assert_tree_is_whole_and_next_write_works(tree, remote, root)

    def test_an_interrupt_while_deleting_rolls_back_and_is_raised_unchanged(self, tree, remote):
        class Interrupted(BaseException):
            pass

        root = tree._ensure_checkout_sync()

        def remove_one_then_interrupt(target, *args, **kwargs):
            os.unlink(f"{target}/a1.md")
            raise Interrupted

        replacement = mock.create_autospec(shutil.rmtree, side_effect=remove_one_then_interrupt)
        with mock.patch.object(git_module, "shutil", _ModuleWith(git_module.shutil, rmtree=replacement)):
            with pytest.raises(Interrupted):
                tree._remove_sync(f"{root}/d")

        assert _call_git("status", "--porcelain", "-uall", cwd=Path(root)) == ""
        assert (Path(root) / "d" / "a1.md").read_text() == "one\n"
        assert _get_head(root) == _get_tip(remote)

    async def test_a_file_that_cannot_be_unlinked_is_reported_and_kept(self, backend, remote):
        root = await backend.working_dir()
        real_unlink = os.unlink

        def refuse_the_note(path, *args, **kwargs):
            if path == f"{root}/MEMORY.md":
                raise PermissionError(13, "Permission denied")
            return real_unlink(path, *args, **kwargs)

        replacement = mock.create_autospec(os.unlink, side_effect=refuse_the_note)
        with _patch_os_of_the_backend(unlink=replacement):
            with pytest.raises(WorkspaceError, match="Could not remove 'MEMORY.md': PermissionError$"):
                await backend.remove(f"{root}/MEMORY.md")

        assert (Path(root) / "MEMORY.md").read_text() == INITIAL
        assert _call_git("status", "--porcelain", "-uall", cwd=Path(root)) == ""
        assert _get_head(root) == _get_tip(remote)

    async def test_a_note_written_before_git_failed_to_stage_it_is_removed_by_the_rollback(
        self, backend, remote
    ):
        root = await backend.working_dir()
        real = GitWorkspaceBackend._run_git

        def fail_to_stage(self, *args, **kwargs):
            if args[0] == "add":
                raise git_module._GitFailure("index.lock exists")
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspaceBackend, "_run_git", autospec=True, side_effect=fail_to_stage):
            with pytest.raises(WorkspaceError):
                await backend.write_bytes(f"{root}/stray.md", b"x\n")

        assert not (Path(root) / "stray.md").exists()
        assert _call_git("status", "--porcelain", "-uall", cwd=Path(root)) == ""
        assert _get_head(root) == _get_tip(remote)

    async def test_the_text_of_an_error_that_is_not_a_git_failure_does_not_reach_the_model(
        self, backend, remote
    ):
        root = await backend.working_dir()
        real = GitWorkspaceBackend._run_network_git

        def fail_push(self, *args, **kwargs):
            if args[0] == "push":
                raise RuntimeError(f"401 for token {SECRET}")
            return real(self, *args, **kwargs)

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with mock.patch.object(
                GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=fail_push
            ):
                with pytest.raises(WorkspaceError) as caught:
                    await backend.write_bytes(f"{root}/a.md", b"lost\n")

        assert SECRET not in str(caught.value)
        assert "RuntimeError" in str(caught.value)
        # The detail is kept for the operator, at debug level.
        log.debug.assert_called_once()
        assert SECRET in str(log.debug.call_args.kwargs["exc_info"])

    async def test_a_tracked_note_is_kept_when_git_cannot_say_whether_it_is_tracked(self, backend, remote):
        root = await backend.working_dir()
        real_network = GitWorkspaceBackend._run_network_git
        real_git = GitWorkspaceBackend._run_git

        def fail_push(self, *args, **kwargs):
            if args[0] == "push":
                raise RuntimeError("boom")
            return real_network(self, *args, **kwargs)

        def fail_listing(self, *args, **kwargs):
            if args[0] == "ls-files":
                raise git_module._GitFailure("index.lock exists")
            return real_git(self, *args, **kwargs)

        with mock.patch.object(GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=fail_push):
            with mock.patch.object(GitWorkspaceBackend, "_run_git", autospec=True, side_effect=fail_listing):
                with pytest.raises(WorkspaceError):
                    await backend.write_bytes(f"{root}/MEMORY.md", b"lost\n")

        fresh_root = await backend.working_dir()
        assert await backend.read_bytes(f"{fresh_root}/MEMORY.md") == INITIAL.encode()
        assert _show(remote, "MEMORY.md") == INITIAL.strip()


@requires_harness
@pytest.mark.anyio
class TestAPushThatLandedButWasReportedAsFailed:
    async def test_the_same_write_is_recognized_as_done_afterwards(self, remote_url, remote, monkeypatch):
        # Two commits of the same content, parent and time would be one commit, and the second push a no-op.
        monkeypatch.setenv("GIT_AUTHOR_DATE", "2026-01-01T00:00:00Z")
        monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-01-01T00:00:00Z")
        operation = MemoryOperation("op-1", "fp-1")
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()
        store = FileMemoryStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        old_tip = _get_tip(remote)
        real = GitWorkspaceBackend._run_network_git

        def push_then_time_out(self, *args, **kwargs):
            output = real(self, *args, **kwargs)
            if args[0] == "push":
                raise git_module._GitFailure("timed out", timed_out=True)
            return output

        with mock.patch.object(
            GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=push_then_time_out
        ):
            with pytest.raises(WorkspaceError):
                await store.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)

        assert _get_head(root) == old_tip
        assert _get_tip(remote) != old_tip
        assert _show(remote, "MEMORY.md") == NOTE.strip()

        monkeypatch.setenv("GIT_AUTHOR_DATE", "2026-01-02T00:00:00Z")
        monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-01-02T00:00:00Z")
        # The checkout is behind the remote, so this write is refused as a conflict and the checkout catches up.
        with _record_network_commands(backend) as commands:
            with pytest.raises(MemoryConflictError):
                await store.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)
        assert commands == ["push", "ls_remote", "fetch"]
        again = await store.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)

        assert again.replayed
        assert _count_commits(remote) == 3
        assert _show(remote, "MEMORY.md").count(NOTE.strip()) == 1


class TestCheckoutState:
    """What a clone leaves behind, and what it knows about the branch that is pushed to."""

    @pytest.mark.parametrize("push_branch", [None, "proposals"])
    def test_a_checkout_that_starts_from_the_pushed_branch_knows_its_commit(
        self, remote, remote_url, push_branch
    ):
        first = GitWorkspaceBackend(remote_url, push_branch=push_branch)
        first._write_bytes_sync(f"{first._ensure_checkout_sync()}/note.md", b"a note\n")
        backend = GitWorkspaceBackend(remote_url, push_branch=push_branch)

        root = backend._ensure_checkout_sync()

        tip = _get_tip(remote, push_branch or "main")
        _assert_settled(backend, root, tip=tip, remote_tip=tip)

    def test_a_checkout_for_a_missing_push_branch_starts_from_branch(self, remote, remote_url, tmp_path):
        _seed(remote, tmp_path / "seed", {"other.md": "other\n"})
        # git ls-remote compares the end of the names, so it lists this branch for "proposals" too.
        _call_git("--git-dir", remote, "update-ref", "refs/heads/old/refs/heads/proposals", "main~1")
        backend = GitWorkspaceBackend(remote_url, push_branch="proposals")

        root = backend._ensure_checkout_sync()

        _assert_settled(backend, root, tip=_get_tip(remote), remote_tip=None)

    @pytest.mark.parametrize("command", ["ls_remote", "fetch"])
    def test_a_clone_that_failed_is_dropped_and_made_again(self, backend, remote, scratch, command):
        failure = _fail_with(git_module._GitFailure("could not resolve host"))
        with _record_network_commands(backend, **{command: failure}) as commands:
            with pytest.raises(WorkspaceError, match="Could not clone .*: could not resolve host"):
                backend._ensure_checkout_sync()

        assert commands[-1] == command
        assert (backend._root, backend._tip, backend._remote_tip) == (None, None, None)
        assert list(scratch.iterdir()) == []
        root = backend._ensure_checkout_sync()
        _assert_settled(backend, root, tip=_get_tip(remote), remote_tip=_get_tip(remote))

    def test_a_push_branch_that_is_deleted_during_the_clone_starts_from_branch(self, remote, remote_url):
        other = GitWorkspaceBackend(remote_url, push_branch="proposals")
        other._write_bytes_sync(f"{other._ensure_checkout_sync()}/first.md", b"first\n")
        backend = GitWorkspaceBackend(remote_url, push_branch="proposals")

        def fetch_after_the_deletion(call):
            if commands.count("fetch") == 1:
                _call_git("--git-dir", remote, "update-ref", "-d", "refs/heads/proposals")
            return call()

        with _record_network_commands(backend, fetch=fetch_after_the_deletion) as commands:
            root = backend._ensure_checkout_sync()

        assert commands == ["ls_remote", "fetch", "ls_remote", "fetch"]
        _assert_settled(backend, root, tip=_get_tip(remote), remote_tip=None)
        assert not (Path(root) / "first.md").exists()
        backend._write_bytes_sync(f"{root}/a.md", b"a\n")
        assert _get_tip(remote, "proposals~1") == _get_tip(remote)

    @requires_harness
    @pytest.mark.anyio
    @pytest.mark.parametrize("command", ["ls_remote", "fetch"])
    async def test_a_clone_that_timed_out_is_not_tried_again(self, backend, scratch, command):
        store = FileMemoryStore(".", workspace=backend)
        timeout = git_module._GitFailure("did not finish in 300 seconds", timed_out=True)
        with _record_network_commands(backend, **{command: _fail_with(timeout)}):
            with pytest.raises(WorkspaceError, match="Could not clone .* did not finish") as first:
                await store.read("MEMORY.md", max_chars=1000)

        with _record_network_commands(backend) as commands:
            with pytest.raises(WorkspaceError) as second:
                await store.write("a.md", NOTE, expected_version=None)
            with pytest.raises(WorkspaceError) as third:
                await store.read("MEMORY.md", max_chars=1000)

        assert commands == []
        assert str(first.value) == str(second.value) == str(third.value)
        assert second.value is not first.value
        assert list(scratch.iterdir()) == []

    def test_a_copy_of_a_backend_whose_clone_timed_out_clones(self, backend):
        timeout = git_module._GitFailure("did not finish in 300 seconds", timed_out=True)
        with _record_network_commands(backend, ls_remote=_fail_with(timeout)):
            with pytest.raises(WorkspaceError):
                backend._ensure_checkout_sync()

        twin = pickle.loads(pickle.dumps(backend))

        assert twin._read_bytes_sync(f"{twin._ensure_checkout_sync()}/MEMORY.md") == INITIAL.encode()

    def test_an_interrupted_clone_is_dropped_and_the_interrupt_is_raised_unchanged(self, backend, scratch):
        interrupt = KeyboardInterrupt()
        with _record_network_commands(backend, fetch=_fail_with(interrupt)) as commands:
            with pytest.raises(KeyboardInterrupt) as caught:
                backend._ensure_checkout_sync()

        assert commands == ["ls_remote", "fetch"]
        assert caught.value is interrupt
        assert (backend._root, backend._tip, backend._remote_tip) == (None, None, None)
        assert list(scratch.iterdir()) == []


class TestAfterAPush:
    """What a write does after its push, depending on where the branch is on the remote."""

    def test_a_push_that_succeeded_is_not_looked_up(self, backend, remote):
        root = backend._ensure_checkout_sync()

        with _record_network_commands(backend) as commands:
            backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push"]
        _assert_settled(backend, root, tip=_get_tip(remote), remote_tip=_get_tip(remote))

    def test_a_push_that_landed_is_a_success_although_git_reported_a_failure(self, backend, remote):
        root = backend._ensure_checkout_sync()
        before = _count_commits(remote)

        def push_and_lose_the_answer(call):
            call()
            raise git_module._GitFailure("the remote end hung up unexpectedly")

        with _record_network_commands(backend, push=push_and_lose_the_answer) as commands:
            backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote"]
        assert _count_commits(remote) == before + 1
        assert _show(remote, "a.md") == "a"
        _assert_settled(backend, root, tip=_get_tip(remote), remote_tip=_get_tip(remote))

    @pytest.mark.parametrize("push_branch", [None, "proposals"])
    def test_a_refused_push_to_a_branch_that_did_not_move_is_an_error(self, remote, remote_url, push_branch):
        # With "proposals" the branch does not exist, neither before nor after the push.
        hook = _add_pre_receive_hook(remote, "echo 'pushes are closed' >&2; exit 1")
        backend = GitWorkspaceBackend(remote_url, push_branch=push_branch)
        root = backend._ensure_checkout_sync()
        tip = _get_tip(remote)

        with mock.patch.object(git_module, "time", autospec=True) as fake_time:
            with _record_network_commands(backend) as commands:
                with pytest.raises(WorkspaceError, match="pushes are closed") as caught:
                    backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert type(caught.value) is WorkspaceError
        assert commands == ["push", "ls_remote", "ls_remote"]
        fake_time.sleep.assert_called_once()
        _assert_settled(backend, root, tip=tip, remote_tip=None if push_branch else tip)
        hook.unlink()
        backend._write_bytes_sync(f"{root}/a.md", b"a\n")
        assert _show(remote, "a.md", push_branch or "main") == "a"

    @requires_harness
    def test_a_branch_that_moves_shortly_after_the_refusal_is_a_conflict(self, backend, remote, remote_url):
        # Another push holds the lock of the branch: this one is refused before the branch moves.
        root = backend._ensure_checkout_sync()
        refusal = git_module._GitFailure("cannot lock ref 'refs/heads/main'")

        with mock.patch.object(git_module, "time", autospec=True) as fake_time:
            fake_time.sleep.side_effect = lambda _: _push_from_elsewhere(remote_url, "other.md")
            with _record_network_commands(backend, push=_fail_with(refusal)) as commands:
                with pytest.raises(MemoryConflictError, match="pushed to by someone else first"):
                    backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote", "ls_remote", "fetch"]
        fake_time.sleep.assert_called_once()
        _assert_settled(backend, root, tip=_get_tip(remote), remote_tip=_get_tip(remote))
        assert (Path(root) / "other.md").exists()

    def test_a_branch_that_was_rewritten_before_push_branch_exists_is_cloned_again(
        self, remote, remote_url, tmp_path
    ):
        backend = GitWorkspaceBackend(remote_url, push_branch="proposals")
        root = backend._ensure_checkout_sync()
        seed = tmp_path / "seed"
        identity = ("-c", "user.name=Reviewer", "-c", "user.email=reviewer@example.com")
        _call_git(*identity, "commit", "--quiet", "--amend", "-m", "rewritten", cwd=seed)
        _call_git("push", "--quiet", "--force", "origin", "HEAD:main", cwd=seed)

        with _record_network_commands(backend) as commands:
            with pytest.raises(WorkspaceError, match="Could not push"):
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote", "ls_remote"]
        assert (backend._root, backend._tip, backend._remote_tip) == (None, None, None)
        backend._write_bytes_sync(f"{backend._ensure_checkout_sync()}/a.md", b"a\n")
        assert _get_tip(remote, "proposals~1") == _get_tip(remote)

    @pytest.mark.parametrize(
        "lookup_error",
        [
            pytest.param(git_module._GitFailure("lookup failed"), id="failed"),
            pytest.param(git_module._GitFailure("lookup failed", timed_out=True), id="timed-out"),
            pytest.param(RuntimeError("lookup failed"), id="not-a-git-failure"),
        ],
    )
    def test_a_remote_that_cannot_be_read_leaves_the_error_of_the_push(self, backend, remote, lookup_error):
        _add_pre_receive_hook(remote, "echo 'pushes are closed' >&2; exit 1")
        root = backend._ensure_checkout_sync()
        tip = _get_tip(remote)

        with _record_network_commands(backend, ls_remote=_fail_with(lookup_error)) as commands:
            with pytest.raises(WorkspaceError, match="pushes are closed") as caught:
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote"]
        assert "lookup failed" not in str(caught.value)
        assert caught.value.__context__ is None
        _assert_settled(backend, root, tip=tip, remote_tip=tip)

    def test_an_interrupt_while_reading_the_remote_rolls_back(self, backend, remote):
        _add_pre_receive_hook(remote, "exit 1")
        root = backend._ensure_checkout_sync()
        tip = _get_tip(remote)
        interrupt = KeyboardInterrupt()

        with _record_network_commands(backend, ls_remote=_fail_with(interrupt)) as commands:
            with pytest.raises(KeyboardInterrupt) as caught:
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote"]
        assert caught.value is interrupt
        _assert_settled(backend, root, tip=tip, remote_tip=tip)

    def test_the_remote_is_not_read_after_a_push_that_timed_out(self, backend, remote):
        root = backend._ensure_checkout_sync()
        tip = _get_tip(remote)
        timeout = git_module._GitFailure("did not finish", timed_out=True)

        with _record_network_commands(backend, push=_fail_with(timeout)) as commands:
            with pytest.raises(WorkspaceError, match="did not finish"):
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push"]
        _assert_settled(backend, root, tip=tip, remote_tip=tip)

    @requires_harness
    @pytest.mark.parametrize("squash", [True, False], ids=["squash-merge", "merge-commit"])
    def test_a_push_branch_that_was_merged_and_deleted_starts_again_from_branch(
        self, remote, remote_url, tmp_path, squash
    ):
        backend, root = _start_from_merged_and_deleted_branch(remote, remote_url, tmp_path, squash=squash)
        main = _get_tip(remote)

        with _record_network_commands(backend) as commands:
            with pytest.raises(MemoryConflictError, match="'proposals' is gone .* again from 'main'"):
                backend._write_bytes_sync(f"{root}/MEMORY.md", b"proposed\nnew line\n")

        assert commands == ["push", "ls_remote", "fetch"]
        assert "refs/heads/proposals" not in _call_git("--git-dir", remote, "for-each-ref")
        _assert_settled(backend, root, tip=main, remote_tip=None)
        assert backend._read_bytes_sync(f"{root}/MEMORY.md") == b"reviewed\n"
        with _record_network_commands(backend) as commands:
            backend._write_bytes_sync(f"{root}/MEMORY.md", b"reviewed\nnew line\n")
            backend._write_bytes_sync(f"{root}/other.md", b"other\n")
        assert commands == ["push", "push"]
        assert _get_tip(remote, "proposals~2") == main
        assert _show(remote, "MEMORY.md", "proposals") == "reviewed\nnew line"
        assert _get_tip(remote) == main

    @requires_harness
    def test_a_push_branch_that_this_task_created_starts_again_when_it_is_deleted(self, remote, remote_url):
        backend = GitWorkspaceBackend(remote_url, push_branch="proposals")
        root = backend._ensure_checkout_sync()
        backend._write_bytes_sync(f"{root}/rejected.md", b"rejected\n")
        _call_git("--git-dir", remote, "update-ref", "-d", "refs/heads/proposals")

        with _record_network_commands(backend) as commands:
            with pytest.raises(MemoryConflictError, match="is gone"):
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote", "fetch"]
        _assert_settled(backend, root, tip=_get_tip(remote), remote_tip=None)
        backend._write_bytes_sync(f"{root}/a.md", b"a\n")
        files = _call_git("--git-dir", remote, "ls-tree", "--name-only", "proposals").split()
        assert files == ["MEMORY.md", "a.md"]

    @requires_harness
    def test_a_push_branch_that_is_deleted_just_before_the_fetch_starts_again_from_branch(
        self, remote, remote_url
    ):
        backend, other = (GitWorkspaceBackend(remote_url, push_branch="proposals") for _ in range(2))
        other_root = other._ensure_checkout_sync()
        other._write_bytes_sync(f"{other_root}/first.md", b"first\n")
        root = backend._ensure_checkout_sync()
        other._write_bytes_sync(f"{other_root}/second.md", b"second\n")

        def fetch_after_the_deletion(call):
            if commands.count("fetch") == 1:
                _call_git("--git-dir", remote, "update-ref", "-d", "refs/heads/proposals")
            return call()

        with _record_network_commands(backend, fetch=fetch_after_the_deletion) as commands:
            with pytest.raises(MemoryConflictError, match="'proposals' is gone .* again from 'main'"):
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote", "fetch", "ls_remote", "fetch"]
        _assert_settled(backend, root, tip=_get_tip(remote), remote_tip=None)
        backend._write_bytes_sync(f"{root}/a.md", b"a\n")
        files = _call_git("--git-dir", remote, "ls-tree", "--name-only", "proposals").split()
        assert files == ["MEMORY.md", "a.md"]

    @pytest.mark.parametrize(
        ("timed_out", "expected"),
        [
            pytest.param(False, ["push", "ls_remote", "fetch", "ls_remote"], id="failed"),
            pytest.param(True, ["push", "ls_remote", "fetch"], id="timed-out"),
        ],
    )
    def test_a_fetch_that_failed_while_push_branch_exists_drops_the_checkout(
        self, remote, remote_url, timed_out, expected
    ):
        backend, other = (GitWorkspaceBackend(remote_url, push_branch="proposals") for _ in range(2))
        root = backend._ensure_checkout_sync()
        other._write_bytes_sync(f"{other._ensure_checkout_sync()}/other.md", b"other\n")
        failure = git_module._GitFailure("the fetch failed", timed_out=timed_out)

        with _record_network_commands(backend, fetch=_fail_with(failure)) as commands:
            with pytest.raises(WorkspaceError, match="Could not update .*: the fetch failed"):
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == expected
        assert (backend._root, backend._tip, backend._remote_tip) == (None, None, None)

    def test_a_deleted_branch_without_a_push_branch_is_an_error(self, backend, remote):
        root = backend._ensure_checkout_sync()
        _call_git("--git-dir", remote, "update-ref", "-d", "refs/heads/main")

        with _record_network_commands(backend) as commands:
            with pytest.raises(WorkspaceError, match="Could not update from the remote") as caught:
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert type(caught.value) is WorkspaceError
        assert commands == ["push", "ls_remote", "fetch"]
        assert _call_git("--git-dir", remote, "for-each-ref") == ""
        # Every later operation reports what is wrong with the configuration.
        with pytest.raises(ValueError, match="Branch 'main' does not exist"):
            backend._ensure_checkout_sync()

    @requires_harness
    @pytest.mark.parametrize("timed_out", [False, True], ids=["failed", "timed-out"])
    def test_a_checkout_that_could_not_be_updated_is_dropped_and_made_again(
        self, backend, remote, remote_url, scratch, timed_out
    ):
        root = backend._ensure_checkout_sync()
        _push_from_elsewhere(remote_url, "other.md")

        def leave_a_lock_and_fail(call):
            # What git leaves behind when it is killed while it fetches into a shallow repository.
            (Path(root) / ".git" / "shallow.lock").touch()
            raise git_module._GitFailure("the fetch failed", timed_out=timed_out)

        with _record_network_commands(backend, fetch=leave_a_lock_and_fail) as commands:
            with pytest.raises(WorkspaceError, match="Could not update .*: the fetch failed") as caught:
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert type(caught.value) is WorkspaceError
        assert commands == ["push", "ls_remote", "fetch"]
        assert (backend._root, backend._tip, backend._remote_tip) == (None, None, None)
        assert not Path(root).exists()
        new_root = backend._ensure_checkout_sync()
        # Nothing of the refused write came along: no commit that was not pushed, and not its note.
        _assert_settled(backend, new_root, tip=_get_tip(remote), remote_tip=_get_tip(remote))
        assert not (Path(new_root) / "a.md").exists()
        # A later conflict fetches again, where the lock file would be in the way.
        _push_from_elsewhere(remote_url, "another.md")
        with pytest.raises(MemoryConflictError):
            backend._write_bytes_sync(f"{new_root}/a.md", b"a\n")
        backend._write_bytes_sync(f"{new_root}/a.md", b"a\n")
        assert _show(remote, "a.md") == "a"

    @pytest.mark.parametrize("command", [("reset", "--quiet", "--hard", "FETCH_HEAD"), ("rev-parse", "HEAD")])
    def test_a_checkout_that_did_not_reach_the_fetched_commit_is_dropped(self, backend, remote_url, command):
        root = backend._ensure_checkout_sync()
        _push_from_elsewhere(remote_url, "other.md")
        real = GitWorkspaceBackend._run_git

        with _record_network_commands(backend) as commands:

            def fail_after_the_fetch(self, *args, **kwargs):
                if commands[-1:] == ["fetch"] and args == command:
                    raise git_module._GitFailure("index.lock exists")
                return real(self, *args, **kwargs)

            with mock.patch.object(
                GitWorkspaceBackend, "_run_git", autospec=True, side_effect=fail_after_the_fetch
            ):
                with pytest.raises(WorkspaceError, match="Could not update .*: index.lock exists"):
                    backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote", "fetch"]
        assert (backend._root, backend._tip, backend._remote_tip) == (None, None, None)

    @pytest.mark.parametrize(
        ("error", "raised", "message"),
        [
            pytest.param(KeyboardInterrupt("stop"), KeyboardInterrupt, "^stop$", id="interrupt"),
            pytest.param(
                RuntimeError(f"401 for {SECRET}"),
                WorkspaceError,
                "^Could not write 'a.md': RuntimeError$",
                id="not-a-git-failure",
            ),
        ],
    )
    def test_another_error_while_updating_drops_the_checkout_too(
        self, backend, remote_url, error, raised, message
    ):
        root = backend._ensure_checkout_sync()
        _push_from_elsewhere(remote_url, "other.md")

        with _record_network_commands(backend, fetch=_fail_with(error)) as commands:
            with pytest.raises(raised, match=message) as caught:
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote", "fetch"]
        assert raised is WorkspaceError or caught.value is error
        assert (backend._root, backend._tip, backend._remote_tip) == (None, None, None)
        assert not Path(root).exists()

    def test_a_checkout_that_cannot_be_rolled_back_is_dropped(self, backend, remote):
        _add_pre_receive_hook(remote, "echo 'pushes are closed' >&2; exit 1")
        root = backend._ensure_checkout_sync()
        real = GitWorkspaceBackend._run_git

        def fail_to_reset(self, *args, **kwargs):
            if args[:3] == ("reset", "--quiet", "--hard"):
                raise git_module._GitFailure("index.lock exists")
            return real(self, *args, **kwargs)

        with _record_network_commands(backend) as commands:
            with mock.patch.object(GitWorkspaceBackend, "_run_git", autospec=True, side_effect=fail_to_reset):
                with pytest.raises(WorkspaceError, match="pushes are closed"):
                    backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote", "ls_remote"]
        assert (backend._root, backend._tip, backend._remote_tip) == (None, None, None)
        assert not Path(root).exists()

    @pytest.mark.parametrize(
        ("error", "raised", "message"),
        [
            pytest.param(
                BlockingIOError("Resource temporarily unavailable"),
                WorkspaceError,
                "pushes are closed",
                id="git-does-not-start",
            ),
            pytest.param(KeyboardInterrupt("stop"), KeyboardInterrupt, "^stop$", id="interrupt"),
        ],
    )
    def test_a_note_of_a_failed_write_is_not_published_later_when_the_rollback_broke_off(
        self, backend, remote, error, raised, message
    ):
        hook = _add_pre_receive_hook(remote, "echo 'pushes are closed' >&2; exit 1")
        root = backend._ensure_checkout_sync()
        real = GitWorkspaceBackend._run_git

        def fail_to_reset(self, *args, **kwargs):
            if args[:3] == ("reset", "--quiet", "--hard"):
                raise error
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspaceBackend, "_run_git", autospec=True, side_effect=fail_to_reset):
            with pytest.raises(raised, match=message):
                backend._write_bytes_sync(f"{root}/failed.md", b"failed\n")
        hook.unlink()
        backend._write_bytes_sync(f"{backend._ensure_checkout_sync()}/later.md", b"later\n")

        files = _call_git("--git-dir", remote, "ls-tree", "--name-only", "main").split()
        assert files == ["MEMORY.md", "later.md"]
        assert _count_commits(remote) == 2

    @requires_harness
    def test_two_pushes_that_overlap_on_the_server_both_end_up_there(self, remote, remote_url, tmp_path):
        slow, fast = GitWorkspaceBackend(remote_url), GitWorkspaceBackend(remote_url)
        root, fast_root = slow._ensure_checkout_sync(), fast._ensure_checkout_sync()
        arrived, release = tmp_path / "arrived", tmp_path / "release"
        # The first push waits in the hook, after the server told it where the branch is. The loop ends
        # by itself, so a failing test does not hang.
        _add_pre_receive_hook(
            remote,
            f"[ -e {arrived} ] && exit 0\ntouch {arrived}\n"
            f"i=0; while [ ! -e {release} ] && [ $i -lt 600 ]; do sleep 0.1; i=$((i+1)); done",
        )
        errors: list[BaseException] = []

        def write_slowly():
            try:
                slow._write_bytes_sync(f"{root}/slow.md", b"slow\n")
            except Exception as error:
                errors.append(error)

        refusals: list[str] = []

        def push(call):
            try:
                return call()
            except git_module._GitFailure as failure:
                refusals.append(failure.stdout)
                raise

        with mock.patch.object(git_module, "time", autospec=True) as fake_time:
            with _record_network_commands(slow, push=push) as commands:
                writer = threading.Thread(target=write_slowly)
                writer.start()
                try:
                    while not arrived.exists() and writer.is_alive():
                        time.sleep(0.05)
                    fast._write_bytes_sync(f"{fast_root}/fast.md", b"fast\n")
                finally:
                    release.touch()
                    writer.join()

        assert [type(error) for error in errors] == [MemoryConflictError]
        assert "[remote rejected]" in refusals[0], "the pushes did not overlap"
        assert commands == ["push", "ls_remote", "fetch"]
        fake_time.sleep.assert_called_once()
        assert 0 <= fake_time.sleep.call_args.args[0] <= 0.5
        _assert_settled(slow, root, tip=_get_tip(remote), remote_tip=_get_tip(remote))
        slow._write_bytes_sync(f"{root}/slow.md", b"slow\n")
        assert (_show(remote, "fast.md"), _show(remote, "slow.md")) == ("fast", "slow")

    @requires_harness
    def test_a_branch_that_moves_again_before_the_fetch_is_followed_to_where_it_is(self, remote, remote_url):
        backend, other = GitWorkspaceBackend(remote_url), GitWorkspaceBackend(remote_url)
        root, other_root = backend._ensure_checkout_sync(), other._ensure_checkout_sync()
        other._write_bytes_sync(f"{other_root}/first.md", b"first\n")

        def fetch_after_another_push(call):
            other._write_bytes_sync(f"{other_root}/second.md", b"second\n")
            return call()

        with _record_network_commands(backend, fetch=fetch_after_another_push) as commands:
            with pytest.raises(MemoryConflictError):
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        assert commands == ["push", "ls_remote", "fetch"]
        _assert_settled(backend, root, tip=_get_tip(remote), remote_tip=_get_tip(remote))
        with _record_network_commands(backend) as commands:
            backend._write_bytes_sync(f"{root}/a.md", b"a\n")
        assert commands == ["push"]

    @requires_harness
    def test_a_push_branch_that_someone_else_created_meanwhile_is_a_conflict(self, remote, remote_url):
        first, second = (GitWorkspaceBackend(remote_url, push_branch="proposals") for _ in range(2))
        first_root, root = first._ensure_checkout_sync(), second._ensure_checkout_sync()
        assert second._remote_tip is None
        first._write_bytes_sync(f"{first_root}/first.md", b"first\n")

        with _record_network_commands(second) as commands:
            with pytest.raises(MemoryConflictError, match="pushed to by someone else first"):
                second._write_bytes_sync(f"{root}/second.md", b"second\n")

        assert commands == ["push", "ls_remote", "fetch"]
        tip = _get_tip(remote, "proposals")
        _assert_settled(second, root, tip=tip, remote_tip=tip)
        second._write_bytes_sync(f"{root}/second.md", b"second\n")
        assert _show(remote, "first.md", "proposals") == "first"
        assert _show(remote, "second.md", "proposals") == "second"


@pytest.mark.anyio
class TestAWriteThatDidNotChangeTheTrackedFile:
    async def test_a_change_to_another_tracked_path_is_not_reported_as_saved(self, backend, remote):
        root = await backend.working_dir()
        real = GitWorkspaceBackend._run_git

        def add_nothing(self, *args, **kwargs):
            if args[0] == "add":
                return ""
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspaceBackend, "_run_git", autospec=True, side_effect=add_nothing):
            with pytest.raises(WorkspaceError, match="MEMORY.md"):
                await backend.write_bytes(f"{root}/MEMORY.md", b"changed\n")

        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""
        assert await backend.read_bytes(f"{root}/MEMORY.md") == INITIAL.encode()
        assert _count_commits(remote) == 1

    async def test_writing_the_same_bytes_again_is_still_a_success(self, backend, remote):
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/MEMORY.md", INITIAL.encode())

        assert _count_commits(remote) == 1


def _does_file_system_ignore_case(directory: Path) -> bool:
    probe = directory / "case-probe"
    probe.write_text("x")
    return (directory / "CASE-PROBE").exists()


def _fold_case(path: str) -> str:
    """``path`` with each part spelled as the directory holds it, as a case-insensitive file system would."""
    path = os.fspath(path)
    if not os.path.isabs(path):
        return path
    current = "/"
    for part in path.split("/"):
        if not part:
            continue
        try:
            names = os.listdir(current)
        except OSError:
            # No such directory: the path does not exist, whatever the spelling.
            return path
        current = os.path.join(
            current,
            part if part in names else next((n for n in names if n.casefold() == part.casefold()), part),
        )
    return current


class _ModuleWith:
    """A module with some of its names replaced; every other name is the module's own."""

    def __init__(self, module, **replaced):
        self._module = module
        self._replaced = replaced

    def __getattr__(self, name):
        if name in self._replaced:
            return self._replaced[name]
        return getattr(self._module, name)


@contextlib.contextmanager
def _patch_os_of_the_backend(*, path=None, **replaced):
    """
    Replace names of ``os`` as workspaces/git.py sees them.

    Patching the ``os`` module itself would show the replacement to every module and thread of the
    process while the context is open, such as the tool that runs the test.
    """
    fake_path = _ModuleWith(git_module.os.path, **(path or {}))
    with mock.patch.object(git_module, "os", _ModuleWith(git_module.os, path=fake_path, **replaced)):
        yield


@contextlib.contextmanager
def _ignore_letter_case():
    """Make a Linux file system look case-insensitive to the existence and identity checks of the backend."""
    with _patch_os_of_the_backend(
        path={"lexists": lambda path, **kwargs: os.path.lexists(_fold_case(path), **kwargs)},
        lstat=lambda path, **kwargs: os.lstat(_fold_case(path), **kwargs),
    ):
        yield


_SPELLINGS = [("notes.md", "Notes.md"), ("docs/notes.md", "Docs/notes.md")]


@pytest.mark.anyio
class TestOtherSpelling:
    @pytest.mark.parametrize(("tracked", "other"), _SPELLINGS)
    async def test_a_write_under_another_spelling_is_refused(
        self, tmp_path, remote, remote_url, tracked, other
    ):
        _seed(remote, tmp_path / "seed", {tracked: "old\n"})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        with _ignore_letter_case():
            with pytest.raises(WorkspaceError, match=f"'{tracked}' with other spelling"):
                await backend.write_bytes(f"{root}/{other}", b"new\n")

        assert (Path(root) / tracked).read_bytes() == b"old\n"
        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""
        assert _count_commits(remote) == 2

    @pytest.mark.parametrize(("tracked", "other"), _SPELLINGS)
    async def test_a_delete_under_another_spelling_is_refused_and_keeps_the_file(
        self, tmp_path, remote, remote_url, tracked, other
    ):
        _seed(remote, tmp_path / "seed", {tracked: "old\n"})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        with _ignore_letter_case():
            with pytest.raises(WorkspaceError, match=f"'{tracked}' with other spelling"):
                await backend.remove(f"{root}/{other}")

        assert (Path(root) / tracked).read_bytes() == b"old\n"
        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""
        assert _count_commits(remote) == 2
        assert tracked in _call_git("--git-dir", remote, "ls-tree", "-r", "--name-only", "main").split()

    async def test_a_rollback_does_not_delete_a_file_found_under_another_spelling(
        self, tmp_path, remote, remote_url
    ):
        _seed(remote, tmp_path / "seed", {"notes.md": "old\n"})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        unlink = mock.create_autospec(os.unlink)
        with _ignore_letter_case(), _patch_os_of_the_backend(unlink=unlink):
            backend._remove_if_untracked("Notes.md")

        unlink.assert_not_called()
        assert (Path(root) / "notes.md").exists()

    @pytest.mark.parametrize(("tracked", "other"), _SPELLINGS)
    async def test_on_this_file_system_the_other_spelling_is_refused_for_a_write_and_a_delete(
        self, tmp_path, remote, remote_url, tracked, other
    ):
        if not _does_file_system_ignore_case(tmp_path):
            pytest.skip("this file system tells names apart by case, so the two spellings are two files")
        _seed(remote, tmp_path / "seed", {tracked: "old\n"})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        with pytest.raises(WorkspaceError, match=f"'{tracked}' with other spelling"):
            await backend.write_bytes(f"{root}/{other}", b"new\n")
        with pytest.raises(WorkspaceError, match=f"'{tracked}' with other spelling"):
            await backend.remove(f"{root}/{other}")

        assert await backend.read_bytes(f"{root}/{tracked}") == b"old\n"
        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""
        assert _count_commits(remote) == 2

    async def test_the_message_spells_the_names_so_that_two_unicode_forms_differ(
        self, tmp_path, remote, remote_url
    ):
        _seed(remote, tmp_path / "seed", {"\u00c9t\u00e9.md": "old\n"})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        with _ignore_letter_case():
            with pytest.raises(WorkspaceError) as caught:
                await backend.write_bytes(f"{root}/\u00e9t\u00e9.md", b"new\n")

        message = str(caught.value)
        assert message.isascii()
        assert "\\xe9t\\xe9.md' is the existing '\\xc9t\\xe9.md' with other spelling" in message

    async def test_a_link_with_the_wrong_case_does_not_point_at_a_file_that_is_not_there(
        self, tmp_path, remote, remote_url
    ):
        if not _does_file_system_ignore_case(tmp_path):
            pytest.skip("this file system tells names apart by case, so Docs is not docs")
        _seed(remote, tmp_path / "seed", {"docs/a.md": "old\n"}, links={"alias": Path("Docs")})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        with pytest.raises(WorkspaceError, match="with other spelling") as caught:
            await backend.write_bytes(f"{root}/alias/new.md", b"new\n")

        assert "docs/new.md" not in str(caught.value)

    async def test_git_keeps_the_names_as_they_are_on_disk(self, backend):
        root = await backend.working_dir()

        assert _call_git("config", "--get", "core.precomposeunicode", cwd=Path(root)) == "false"


def _does_file_system_ignore_unicode_form(directory: Path) -> bool:
    composed = unicodedata.normalize("NFC", "\u00e9t\u00e9-probe")
    (directory / composed).write_text("x")
    return (directory / unicodedata.normalize("NFD", composed)).exists()


def _does_file_system_keep_unicode_form(directory: Path) -> bool:
    decomposed = unicodedata.normalize("NFD", "\u00e9t\u00e9-keep")
    (directory / decomposed).write_text("x")
    return decomposed in os.listdir(directory)


def _seed_names(remote: Path, work: Path, files: dict[str, str]) -> None:
    """
    Commit ``files`` with exactly these names, whatever the file system does to them.

    The names go into the index directly, so two names that this file system treats as one can both be
    committed, as a Linux machine would.
    """
    _call_git("clone", "--quiet", remote, work)
    # Git on macOS would otherwise turn a decomposed name into the composed one.
    _call_git("config", "core.precomposeunicode", "false", cwd=work)
    for index, (name, content) in enumerate(files.items()):
        blob = work / f"blob-{index}"
        blob.write_text(content)
        sha = _call_git("hash-object", "-w", blob, cwd=work)
        _call_git("update-index", "--add", "--cacheinfo", f"100644,{sha},{name}", cwd=work)
        blob.unlink()
    _call_git(
        "-c",
        "user.name=Seed",
        "-c",
        "user.email=seed@example.com",
        "commit",
        "--quiet",
        "-m",
        "seed",
        cwd=work,
    )
    _call_git("push", "--quiet", "origin", "HEAD:refs/heads/main", cwd=work)


def _list_names_in_head(remote: Path) -> list[str]:
    listing = _call_git(
        "--git-dir", remote, "-c", "core.quotepath=false", "ls-tree", "-r", "--name-only", "main"
    )
    return sorted(listing.splitlines())


@pytest.mark.anyio
class TestARemoteWithNamesThatCollide:
    async def test_a_checkout_that_is_not_clean_is_refused(self, remote_url, scratch):
        real = GitWorkspaceBackend._run_git

        def dirty(self, *args, **kwargs):
            if args[:2] == ("status", "--porcelain"):
                return " M README.md"
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspaceBackend, "_run_git", autospec=True, side_effect=dirty):
            with pytest.raises(WorkspaceError, match="names are the same on this file system") as caught:
                await GitWorkspaceBackend(remote_url).working_dir()

        assert "README.md" not in str(caught.value)
        assert caught.value.__cause__ is None
        assert list(scratch.iterdir()) == []

    @pytest.mark.parametrize(
        ("upper", "lower"),
        [
            pytest.param("upper\n", "lower\n", id="different-content"),
            pytest.param("same\n", "same\n", id="same-content"),
        ],
    )
    async def test_names_that_differ_only_in_letter_case_are_refused_on_this_file_system(
        self, tmp_path, remote, remote_url, scratch, upper, lower
    ):
        if not _does_file_system_ignore_case(tmp_path):
            pytest.skip("this file system tells names apart by case, so the two names are two files")
        _seed_names(remote, tmp_path / "seed-names", {"README.md": upper, "readme.md": lower})
        before = _get_tip(remote)

        with pytest.raises(WorkspaceError, match="names are the same on this file system"):
            await GitWorkspaceBackend(remote_url).working_dir()

        assert _get_tip(remote) == before
        assert {"README.md", "readme.md"} <= set(_list_names_in_head(remote))
        assert list(scratch.iterdir()) == []

    async def test_a_name_missing_from_the_listing_is_refused_on_any_file_system(
        self, tmp_path, remote, remote_url, scratch
    ):
        _seed_names(remote, tmp_path / "seed-names", {"README.md": "same\n", "readme.md": "same\n"})
        real_listdir = os.listdir

        def hide_lower(path="."):
            return [name for name in real_listdir(path) if name != "readme.md"]

        with (
            _ignore_letter_case(),
            _patch_os_of_the_backend(listdir=hide_lower),
            pytest.raises(WorkspaceError, match="names are the same on this file system"),
        ):
            await GitWorkspaceBackend(remote_url).working_dir()

        assert list(scratch.iterdir()) == []

    def test_the_listing_of_a_directory_is_read_once(self, tmp_path):
        (tmp_path / "a.md").write_text("x")
        (tmp_path / "b.md").write_text("x")
        root = os.path.realpath(tmp_path)
        listings: dict[str, list[str]] = {}
        listdir = mock.create_autospec(os.listdir, side_effect=os.listdir)
        with _patch_os_of_the_backend(listdir=listdir):
            for name in ("a.md", "b.md"):
                GitWorkspaceBackend._refuse_other_spelling(f"{root}/{name}", root, name, listings)

        assert listdir.call_count == 1

    @pytest.mark.parametrize(
        ("composed_content", "decomposed_content"),
        [
            pytest.param("composed\n", "decomposed\n", id="different-content"),
            pytest.param("same\n", "same\n", id="same-content"),
        ],
    )
    async def test_two_unicode_forms_of_one_name_are_refused_on_this_file_system(
        self, tmp_path, remote, remote_url, scratch, composed_content, decomposed_content
    ):
        if not _does_file_system_ignore_unicode_form(tmp_path):
            pytest.skip("this file system tells the two Unicode forms of a name apart")
        composed = unicodedata.normalize("NFC", "\u00e9t\u00e9.md")
        decomposed = unicodedata.normalize("NFD", "\u00e9t\u00e9.md")
        _seed_names(
            remote, tmp_path / "seed-names", {composed: composed_content, decomposed: decomposed_content}
        )
        before = _get_tip(remote)

        with pytest.raises(WorkspaceError, match="names are the same on this file system"):
            await GitWorkspaceBackend(remote_url).working_dir()

        assert _get_tip(remote) == before
        assert {composed, decomposed} <= set(_list_names_in_head(remote))
        assert list(scratch.iterdir()) == []


@pytest.mark.anyio
class TestADecomposedName:
    async def test_a_write_with_the_same_spelling_updates_the_one_tracked_file(
        self, tmp_path, remote, remote_url
    ):
        if not _does_file_system_keep_unicode_form(tmp_path):
            pytest.skip("this file system turns a decomposed name into a composed one")
        decomposed = unicodedata.normalize("NFD", "\u00e9t\u00e9.md")
        _seed_names(remote, tmp_path / "seed-names", {decomposed: "old\n"})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/{decomposed}", b"new\n")

        assert [name for name in _list_names_in_head(remote) if name != "MEMORY.md"] == [decomposed]
        assert (
            _call_git("-c", "core.precomposeunicode=false", "--git-dir", remote, "show", f"main:{decomposed}")
            == "new"
        )
        assert _call_git("status", "--porcelain", cwd=Path(root)) == ""


@pytest.mark.anyio
class TestWhatTheRemoteCannotChange:
    @pytest.fixture
    def worker_config(self, tmp_path, monkeypatch):
        def write(text: str) -> Path:
            config = tmp_path / "worker.gitconfig"
            config.write_text(text)
            monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(config))
            return config

        return write

    async def test_a_filter_driver_of_the_worker_is_not_run(
        self, tmp_path, remote, remote_url, worker_config
    ):
        _seed(remote, tmp_path / "seed", {".gitattributes": "* filter=evil\n"})
        marker = tmp_path / "filter-ran"
        script = tmp_path / "filter.sh"
        script.write_text(f"#!/bin/sh\ntouch {marker}\ncat\n")
        script.chmod(script.stat().st_mode | stat.S_IXUSR)
        worker_config(f'[filter "evil"]\n\tclean = {script}\n\tsmudge = {script}\n')
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert _show(remote, "note.md") == "a note"
        assert not marker.exists()

    async def test_bytes_come_back_as_they_were_written_despite_eol_attributes(
        self, tmp_path, remote, remote_url
    ):
        _seed(remote, tmp_path / "seed", {".gitattributes": "* text eol=crlf\n"})
        first = GitWorkspaceBackend(remote_url)
        await first.write_bytes(f"{await first.working_dir()}/note.md", b"one\ntwo\n")

        second = GitWorkspaceBackend(remote_url)

        assert await second.read_bytes(f"{await second.working_dir()}/note.md") == b"one\ntwo\n"

    async def test_a_signing_setting_of_the_worker_does_not_block_writes(
        self, remote, remote_url, worker_config
    ):
        worker_config("[commit]\n\tgpgsign = true\n[gpg]\n\tprogram = /nonexistent/gpg\n")
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert _show(remote, "note.md") == "a note"


@pytest.mark.anyio
class TestNoVerifyCoversTheCommitAndPushHooks:
    """With ``core.hooksPath`` not set, ``--no-verify`` alone stops pre-commit, commit-msg and pre-push.

    The other hooks, such as post-commit, are stopped only by ``core.hooksPath``: ``TestRepositoryHooks``.
    """

    async def test_no_hook_runs_even_if_the_hooks_path_were_not_set(self, backend, remote, tmp_path):
        real = GitWorkspaceBackend._run_git

        def without_hooks_path(self, *args, **kwargs):
            if args[:2] == ("config", "core.hooksPath"):
                return ""
            return real(self, *args, **kwargs)

        with mock.patch.object(
            GitWorkspaceBackend, "_run_git", autospec=True, side_effect=without_hooks_path
        ):
            root = await backend.working_dir()
            hooks = Path(root) / ".git" / "hooks"
            hooks.mkdir(exist_ok=True)
            for name in ("pre-commit", "commit-msg", "pre-push"):
                hook = hooks / name
                hook.write_text(f"#!/bin/sh\ntouch {tmp_path / name}\n")
                hook.chmod(hook.stat().st_mode | stat.S_IXUSR)

            await backend.write_bytes(f"{root}/note.md", b"a note\n")

        configured = _is_hooks_path_configured(root)
        assert not configured
        assert _show(remote, "note.md") == "a note"
        for name in ("pre-commit", "commit-msg", "pre-push"):
            assert not (tmp_path / name).exists()


@pytest.mark.anyio
class TestFurtherCredentialChecks:
    @pytest.fixture
    def connection(self, monkeypatch):
        extra = {
            "conn_type": "git",
            "login": "bot",
            "password": SECRET,
            "host": "https://example.invalid/memory.git",
        }
        monkeypatch.setenv(f"AIRFLOW_CONN_{CONN_ID.upper()}", json.dumps(extra))

    @requires_git_provider
    async def test_a_git_error_that_names_the_token_is_scrubbed_and_the_environment_restored(
        self, connection, monkeypatch, scratch, tmp_path
    ):
        monkeypatch.delenv("AIRFLOW_GIT_TOKEN", raising=False)
        monkeypatch.delenv("GIT_CONFIG_COUNT", raising=False)
        backend = GitWorkspaceBackend("https://example.invalid/acme/memory.git", conn_id=CONN_ID)
        seen = tmp_path / "seen"
        _use_git_wrapper(
            monkeypatch,
            tmp_path,
            f"""
case "$1" in ls-remote)
    printf '%s\\n' "$AIRFLOW_GIT_TOKEN" "$GIT_CONFIG_COUNT" "$*" > {seen}
    echo "$AIRFLOW_GIT_TOKEN"
    echo "fatal: unable to access 'https://bot:$AIRFLOW_GIT_TOKEN@example.invalid/acme/memory.git/'" >&2
    exit 128
esac
""",
        )

        with pytest.raises(WorkspaceError) as caught:
            await backend.working_dir()

        error = caught.value
        while error is not None:
            assert SECRET not in str(error)
            error = error.__cause__ or error.__context__
        assert "example.invalid" in str(caught.value)
        assert "stdout: ***" in str(caught.value)
        assert list(scratch.iterdir()) == []
        # The token is handed to git in the environment while the command runs, never in its arguments.
        token, config_count, arguments = seen.read_text().splitlines()
        assert token == SECRET
        assert config_count
        assert SECRET not in arguments
        assert "AIRFLOW_GIT_TOKEN" not in os.environ
        assert "GIT_CONFIG_COUNT" not in os.environ

    async def test_every_git_command_asks_for_redacted_traces_and_messages_in_english(
        self, backend, monkeypatch, tmp_path
    ):
        monkeypatch.setenv("GIT_TRACE_REDACT", "0")
        monkeypatch.setenv("LC_ALL", "de_DE.UTF-8")
        monkeypatch.setenv("LANGUAGE", "de")
        seen = tmp_path / "seen"
        _use_git_wrapper(monkeypatch, tmp_path, f'echo "$1 $GIT_TRACE_REDACT $LC_ALL $LANGUAGE" >> {seen}')

        root = await backend.working_dir()
        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        # GitPython runs git init, which has no credentials to show.
        lines = [line.split() for line in seen.read_text().splitlines() if not line.startswith("init ")]
        assert {"ls-remote", "fetch", "push", "add"} <= {command for command, *_ in lines}
        assert {tuple(environment) for _, *environment in lines} == {("1", "C", "C")}


def _get_warnings(log: mock.Mock) -> list[str]:
    """The text of the warnings, with their parameters filled in."""
    return [call.args[0] % call.args[1:] for call in log.warning.call_args_list]


class TestWarnings:
    """The task log says why an operation failed, once, and is quiet when nothing went wrong."""

    @staticmethod
    def _fail_to_clone(backend, remote, remote_url):
        with _record_network_commands(backend, ls_remote=_fail_with(git_module._GitFailure("no route"))):
            backend._ensure_checkout_sync()

    @staticmethod
    def _fail_to_find_the_branch(backend, remote, remote_url):
        _call_git("--git-dir", remote, "update-ref", "-d", "refs/heads/main")
        backend._ensure_checkout_sync()

    @staticmethod
    def _fail_to_push(backend, remote, remote_url):
        root = backend._ensure_checkout_sync()
        _add_pre_receive_hook(remote, "echo 'pushes are closed' >&2; exit 1")
        backend._write_bytes_sync(f"{root}/a.md", b"a\n")

    @staticmethod
    def _fail_to_push_without_a_git_failure(backend, remote, remote_url):
        root = backend._ensure_checkout_sync()
        with _record_network_commands(backend, push=_fail_with(RuntimeError(f"401 for {SECRET}"))):
            backend._write_bytes_sync(f"{root}/a.md", b"a\n")

    @staticmethod
    def _fail_to_follow_the_remote(backend, remote, remote_url):
        root = backend._ensure_checkout_sync()
        _push_from_elsewhere(remote_url, "other.md")
        with _record_network_commands(backend, fetch=_fail_with(git_module._GitFailure("fetch failed"))):
            backend._write_bytes_sync(f"{root}/a.md", b"a\n")

    @staticmethod
    def _fail_to_remove(backend, remote, remote_url):
        root = backend._ensure_checkout_sync()

        def refuse(path):
            raise PermissionError(f"denied for {SECRET}")

        with _patch_os_of_the_backend(unlink=refuse):
            backend._remove_sync(f"{root}/MEMORY.md")

    @pytest.mark.parametrize(
        ("fail", "error", "message"),
        [
            pytest.param(_fail_to_clone, WorkspaceError, "Could not clone .*: no route", id="clone"),
            pytest.param(
                _fail_to_find_the_branch, ValueError, "Branch 'main' does not exist", id="missing-branch"
            ),
            pytest.param(
                _fail_to_push, WorkspaceError, "(?s)Could not push 'a.md'.*pushes are closed", id="push"
            ),
            pytest.param(
                _fail_to_push_without_a_git_failure,
                WorkspaceError,
                "^Could not write 'a.md': RuntimeError$",
                id="not-a-git-failure",
            ),
            pytest.param(
                _fail_to_follow_the_remote,
                WorkspaceError,
                "Could not update from the remote .*: fetch failed",
                id="resync",
            ),
            pytest.param(
                _fail_to_remove,
                WorkspaceError,
                "^Could not remove 'MEMORY.md': PermissionError$",
                id="remove",
            ),
        ],
    )
    def test_a_failed_operation_is_one_warning(self, backend, remote, remote_url, fail, error, message):
        with mock.patch.object(git_module, "log", autospec=True) as log:
            with pytest.raises(error, match=message):
                fail(backend, remote, remote_url)

        warnings = _get_warnings(log)
        assert len(warnings) == 1
        assert re.search(message, warnings[0])

    def test_an_interrupt_is_no_warning(self, backend):
        with mock.patch.object(git_module, "log", autospec=True) as log:
            with _record_network_commands(backend, ls_remote=_fail_with(KeyboardInterrupt())):
                with pytest.raises(KeyboardInterrupt):
                    backend._ensure_checkout_sync()

        log.warning.assert_not_called()

    @requires_harness
    @pytest.mark.anyio
    async def test_a_conflict_after_which_the_write_succeeds_is_no_warning(self, backend, remote, remote_url):
        store = FileMemoryStore(".", workspace=backend)
        await backend.working_dir()
        await anyio.to_thread.run_sync(_push_from_elsewhere, remote_url, "other.md")

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with pytest.raises(MemoryConflictError):
                await store.write("a.md", NOTE, expected_version=None)
            await store.write("a.md", NOTE, expected_version=None)

        assert _show(remote, "a.md") == NOTE.strip()
        log.warning.assert_not_called()
        log.info.assert_not_called()

    def test_a_push_that_landed_although_it_was_reported_as_failed_is_only_an_info(self, backend):
        root = backend._ensure_checkout_sync()

        def push_and_lose_the_answer(call):
            call()
            raise git_module._GitFailure("the remote end hung up unexpectedly")

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with _record_network_commands(backend, push=push_and_lose_the_answer):
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        log.info.assert_called_once()
        log.warning.assert_not_called()

    @requires_harness
    def test_a_start_from_branch_is_only_an_info(self, remote, remote_url, tmp_path):
        backend, root = _start_from_merged_and_deleted_branch(remote, remote_url, tmp_path)

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with pytest.raises(MemoryConflictError):
                backend._write_bytes_sync(f"{root}/a.md", b"a\n")

        log.info.assert_called_once()
        log.warning.assert_not_called()

    def test_a_clone_that_timed_out_is_warned_about_once(self, backend):
        timeout = git_module._GitFailure("did not finish in 300 seconds", timed_out=True)
        with mock.patch.object(git_module, "log", autospec=True) as log:
            with _record_network_commands(backend, ls_remote=_fail_with(timeout)):
                for _ in range(3):
                    with pytest.raises(WorkspaceError):
                        backend._ensure_checkout_sync()

        assert len(_get_warnings(log)) == 1

    @pytest.mark.enable_redact
    @pytest.mark.parametrize("is_registered", [True, False], ids=["registered", "only-in-the-hook"])
    def test_a_secret_is_not_in_the_warning(self, remote_url, registered_secret, is_registered):
        backend = GitWorkspaceBackend(remote_url)
        secret = registered_secret
        if not is_registered:
            secret = "tok-of-the-hook-77ab"
            backend._hook = SimpleNamespace(repo_url=remote_url, auth_token=secret)
        # Not through _GitFailure, which is built from text that was already scrubbed.
        failure = ValueError(f"The helper refused {secret}.")

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with mock.patch.object(
                GitWorkspaceBackend, "_create_checkout", autospec=True, side_effect=failure
            ):
                with pytest.raises(ValueError, match="The helper refused"):
                    backend._ensure_checkout_sync()

        assert "The helper refused ***." in _get_warnings(log)[0]


class _AppHook:
    """A git provider hook that creates a token on first use, as it does for a GitHub App."""

    auth_token = SECRET
    env: dict[str, str] = {}

    def __init__(self, repo_url: str, *, uses_github_app_auth: bool = True) -> None:
        self.repo_url = repo_url
        self.uses_github_app_auth = uses_github_app_auth
        self.github_app_token_exp: str | None = None
        self.is_entered = False

    @contextlib.contextmanager
    def configure_hook_env(self):
        self.github_app_token_exp = "2026-01-01T01:00:00Z"
        self.is_entered = True
        try:
            yield
        finally:
            self.is_entered = False


class TestNewGitHubAppToken:
    @pytest.fixture
    def fake_time(self):
        """A clock that moves only while the backend sleeps."""
        with mock.patch.object(git_module, "time", autospec=True) as fake:
            fake.monotonic.return_value = 1000.0

            def sleep(seconds):
                fake.monotonic.return_value += seconds

            fake.sleep.side_effect = sleep
            yield fake

    @staticmethod
    def _build_backend(remote_url: str, **kwargs) -> GitWorkspaceBackend:
        backend = GitWorkspaceBackend(remote_url, conn_id=CONN_ID)
        backend._hook = _AppHook(remote_url, **kwargs)
        return backend

    @staticmethod
    @contextlib.contextmanager
    def _replace_runs(*outcomes):
        """Give ``outcomes`` one after another as the results of the git commands that talk to the remote."""
        with mock.patch.object(
            GitWorkspaceBackend, "_run_with_time_limit", autospec=True, side_effect=outcomes
        ) as run:
            yield run

    def test_a_command_that_fails_with_a_new_token_is_tried_again(self, remote_url, tmp_path, fake_time):
        backend = self._build_backend(remote_url)
        was_in_environment = []
        sleep = fake_time.sleep.side_effect

        def sleep_and_look(seconds):
            was_in_environment.append(backend._hook.is_entered)
            sleep(seconds)

        fake_time.sleep.side_effect = sleep_and_look

        with self._replace_runs(git_module._GitFailure("Repository not found"), "the output") as run:
            assert backend._run_network_git("fetch", cwd=str(tmp_path)) == "the output"

        assert run.call_count == 2
        assert fake_time.sleep.call_args_list == [mock.call(2.0)]
        assert was_in_environment == [False]

    @pytest.mark.parametrize(
        ("uses_github_app_auth", "age", "failure"),
        [
            pytest.param(False, 0, git_module._GitFailure("Repository not found"), id="not-an-app"),
            pytest.param(True, 61, git_module._GitFailure("Repository not found"), id="older-token"),
            pytest.param(True, 0, git_module._GitFailure("timed out", timed_out=True), id="timed-out"),
            pytest.param(
                True,
                0,
                git_module._GitFailure("refused", "To x\n!\tHEAD:refs/heads/main\t[rejected]\nDone"),
                id="refused-by-the-remote",
            ),
        ],
    )
    def test_any_other_failure_is_not_tried_again(
        self, remote_url, tmp_path, fake_time, uses_github_app_auth, age, failure
    ):
        backend = self._build_backend(remote_url, uses_github_app_auth=uses_github_app_auth)
        with self._replace_runs("the output"):
            backend._run_network_git("ls-remote", cwd=str(tmp_path))
        fake_time.monotonic.return_value += age

        with self._replace_runs(failure) as run:
            with pytest.raises(git_module._GitFailure) as caught:
                backend._run_network_git("push", cwd=str(tmp_path))

        assert caught.value is failure
        assert run.call_count == 1
        fake_time.sleep.assert_not_called()

    def test_after_five_failures_the_next_command_does_not_wait(self, remote_url, tmp_path, fake_time):
        backend = self._build_backend(remote_url)
        failures = [git_module._GitFailure(f"failure {number}") for number in range(6)]

        with self._replace_runs(*failures) as run:
            with pytest.raises(git_module._GitFailure, match="failure 4"):
                backend._run_network_git("ls-remote", cwd=str(tmp_path))
            assert run.call_count == 5
            assert fake_time.sleep.call_args_list == [mock.call(wait) for wait in (2.0, 4.0, 8.0, 15.0)]

            with pytest.raises(git_module._GitFailure, match="failure 5"):
                backend._run_network_git("ls-remote", cwd=str(tmp_path))

        assert run.call_count == 6
        assert fake_time.sleep.call_count == 4


@pytest.mark.anyio
class TestTimeout:
    async def test_a_hung_push_is_killed_and_rolled_back(self, remote_url, remote, monkeypatch, tmp_path):
        pid_file = tmp_path / "hook.pid"
        hook = remote / "hooks" / "pre-receive"
        # exec keeps the pid, so the recorded one is the pid of the sleep. The sleep ends by itself,
        # so a watchdog that did not kill it would be noticed, and a regression cannot hang CI for long.
        hook.write_text(f"#!/bin/sh\necho $$ > {pid_file}\nexec sleep 90\n")
        hook.chmod(hook.stat().st_mode | stat.S_IXUSR)
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()
        # The timer counts from the start of git, so it must be long enough for the hook to have started.
        # The hook starts within a fraction of a second; 5 s is far above that, and still well below
        # the 90 s the hook would sleep if nothing killed it.
        monkeypatch.setattr(git_module, "_NETWORK_TIMEOUT", 5.0)
        pid = None
        try:
            with _record_network_commands(backend) as commands:
                with pytest.raises(WorkspaceError) as caught:
                    await backend.write_bytes(f"{root}/note.md", b"a note\n")
            pid = _read_hook_pid(pid_file)
            assert pid is not None, f"the hook never started, so nothing was killed: {caught.value}"
            gone = _wait_until_gone(pid)
        finally:
            pid = _read_hook_pid(pid_file)
            if pid is not None:
                _kill(pid)

        assert gone
        assert commands == ["push"], "the remote was read after a timeout"
        assert _get_head(root) == _get_tip(remote)
        assert not (Path(root) / "note.md").exists()

    async def test_the_child_processes_are_stopped_on_a_worker_without_ps_and_pgrep(
        self, remote_url, remote, monkeypatch, tmp_path
    ):
        hook_pid, child_pid, finished = (tmp_path / name for name in ("hook.pid", "child.pid", "finished"))
        # The hook ends by itself, so a regression makes the write wait for it but does not hang.
        _add_pre_receive_hook(
            remote,
            f"echo $$ > {hook_pid}\n{shutil.which('sleep')} 25 &\necho $! > {child_pid}\nwait\n"
            f"echo > {finished}",
        )
        only_git = tmp_path / "bin"
        only_git.mkdir()
        (only_git / "git").write_text(f'#!/bin/sh\nexec {shutil.which("git")} "$@"\n')
        (only_git / "git").chmod(0o755)
        monkeypatch.setenv("PATH", str(only_git))
        assert shutil.which("ps") is None
        assert shutil.which("pgrep") is None
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()
        monkeypatch.setattr(git_module, "_NETWORK_TIMEOUT", 5.0)
        try:
            with pytest.raises(WorkspaceError) as caught:
                await backend.write_bytes(f"{root}/note.md", b"a note\n")
            hook_finished = finished.exists()
            pids = [_read_hook_pid(hook_pid), _read_hook_pid(child_pid)]
            assert None not in pids, "the hook never started, so nothing was stopped"
            gone = [_wait_until_gone(pid) for pid in pids]
        finally:
            for pid in (_read_hook_pid(hook_pid), _read_hook_pid(child_pid)):
                if pid is not None:
                    _kill(pid)

        assert not hook_finished
        assert gone == [True, True]
        assert "did not finish in 5 seconds" in str(caught.value)
        assert _get_head(root) == _get_tip(remote)

    def test_an_interrupt_stops_the_child_processes_and_is_raised_unchanged(self, backend, remote, tmp_path):
        class Interrupted(BaseException):
            pass

        pid_file = tmp_path / "hook.pid"
        _add_pre_receive_hook(remote, f"echo $$ > {pid_file}\nexec sleep 90")
        root = backend._ensure_checkout_sync()
        interrupted = []

        class InterruptedPopen(subprocess.Popen):
            def wait(self, *args, **kwargs):
                if not interrupted:
                    interrupted.append(True)
                    # The hook runs until it is killed, so there is no hurry to interrupt it.
                    while _read_hook_pid(pid_file) is None and self.poll() is None:
                        time.sleep(0.05)
                    raise Interrupted
                return super().wait(*args, **kwargs)

        fake = _ModuleWith(subprocess, Popen=InterruptedPopen)
        try:
            with mock.patch.object(git_module, "subprocess", fake):
                with pytest.raises(Interrupted):
                    backend._write_bytes_sync(f"{root}/note.md", b"a note\n")
            pid = _read_hook_pid(pid_file)
            assert pid is not None, "the hook never started, so nothing was stopped"
            gone = _wait_until_gone(pid)
        finally:
            pid = _read_hook_pid(pid_file)
            if pid is not None:
                _kill(pid)

        assert gone
        assert _get_head(root) == _get_tip(remote)

    def test_a_process_that_git_leaves_running_does_not_write_over_the_output(self, backend, tmp_path):
        class SharedFile:
            """A temporary file to which another process writes as soon as its position is moved."""

            def __init__(self):
                self._file = tempfile.TemporaryFile()

            def __enter__(self):
                return self

            def __exit__(self, *exc_info):
                self._file.close()

            def fileno(self):
                return self._file.fileno()

            def seek(self, position):
                self._file.seek(position)
                os.write(self._file.fileno(), b"LATE")

            def read(self):
                return self._file.read()

        fake = _ModuleWith(tempfile, TemporaryFile=SharedFile)
        with mock.patch.object(git_module, "tempfile", fake):
            output = backend._run_with_time_limit(
                ["echo", "abcdef refs/heads/main"], cwd=str(tmp_path), env=dict(os.environ)
            )

        assert output == "abcdef refs/heads/main\n"

    def test_a_git_that_does_not_die_is_not_waited_for_without_end(self, backend, monkeypatch, tmp_path):
        backend._ensure_checkout_sync()
        monkeypatch.setattr(git_module, "_NETWORK_TIMEOUT", 0.1)
        monkeypatch.setattr(git_module, "_KILL_TIMEOUT", 0.1)
        started = []

        class Unkillable(subprocess.Popen):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                started.append(self)

            def kill(self):
                """Has no effect yet, as on a process in an uninterruptible sleep."""

        fake = _ModuleWith(subprocess, Popen=Unkillable)
        try:
            with mock.patch.object(git_module, "subprocess", fake):
                with pytest.raises(git_module._GitFailure, match="did not finish") as caught:
                    backend._run_with_time_limit(["sleep", "30"], cwd=str(tmp_path), env=dict(os.environ))
            still_there = started[0].poll() is None
        finally:
            for process in started:
                subprocess.Popen.kill(process)
                process.wait()

        assert caught.value.timed_out
        assert still_there

    def test_a_process_that_git_leaves_running_is_not_waited_for(
        self, backend, remote, monkeypatch, tmp_path
    ):
        pid_file = tmp_path / "pid"
        root = backend._ensure_checkout_sync()
        # It inherits the output of git, and runs for much longer than git may take.
        _use_git_wrapper(
            monkeypatch, tmp_path, f"""[ "$1" = push ] && sh -c 'echo $$ > {pid_file}; exec sleep 90' &"""
        )
        monkeypatch.setattr(git_module, "_NETWORK_TIMEOUT", 30.0)
        try:
            with _record_network_commands(backend) as commands:
                backend._write_bytes_sync(f"{root}/note.md", b"a note\n")
            pid = _read_hook_pid(pid_file)
            assert pid is not None
            still_there = _is_running(pid)
        finally:
            pid = _read_hook_pid(pid_file)
            if pid is not None:
                _kill(pid)

        assert still_there
        assert commands == ["push"]
        assert _show(remote, "note.md") == "a note"


@pytest.mark.anyio
class TestFurtherChecks:
    async def test_a_symbolic_link_into_the_git_directory_is_refused(self, tmp_path, remote, remote_url):
        _seed(remote, tmp_path / "seed", {}, links={"x": Path(".git"), "y": Path(".GIT")})
        backend = GitWorkspaceBackend(remote_url)
        root = await backend.working_dir()
        config = (Path(root) / ".git" / "config").read_text()

        for name in ("x", "y"):
            with pytest.raises(ValueError, match="starts with '.git'"):
                await backend.write_bytes(f"{root}/{name}/config", b"evil")

        assert (Path(root) / ".git" / "config").read_text() == config

    async def test_a_missing_git_executable_is_reported_as_such(self, remote_url, monkeypatch, scratch):
        monkeypatch.setattr(Git, "GIT_PYTHON_GIT_EXECUTABLE", "/nonexistent/git")

        with pytest.raises(WorkspaceError, match="git executable was not found"):
            await GitWorkspaceBackend(remote_url).working_dir()

        assert list(scratch.iterdir()) == []

    async def test_a_connection_without_the_git_provider_points_at_the_extra(self, remote_url, scratch):
        with mock.patch.dict(sys.modules, {"airflow.providers.git.hooks.git": None}):
            with pytest.raises(ValueError, match="memory-git"):
                await GitWorkspaceBackend(remote_url, conn_id=CONN_ID).working_dir()

        assert list(scratch.iterdir()) == []

    async def test_a_failed_import_of_gitpython_mentions_the_git_executable(self, remote_url, scratch):
        with mock.patch.dict(sys.modules, {"git": None}):
            with pytest.raises(ValueError, match="git executable"):
                await GitWorkspaceBackend(remote_url).working_dir()

        assert list(scratch.iterdir()) == []

    async def test_a_missing_psutil_is_reported_before_git_talks_to_the_remote(
        self, remote_url, scratch, monkeypatch, tmp_path
    ):
        seen = tmp_path / "seen"
        _use_git_wrapper(monkeypatch, tmp_path, f'echo "$1" >> {seen}')

        with mock.patch.dict(sys.modules, {"psutil": None}):
            with pytest.raises(ValueError, match="needs psutil.*memory-git"):
                await GitWorkspaceBackend(remote_url).working_dir()

        assert "ls-remote" not in seen.read_text().split()
        assert list(scratch.iterdir()) == []

    def test_a_git_executable_that_cannot_be_run_is_reported_as_missing(self, backend, monkeypatch, tmp_path):
        not_executable = tmp_path / "git"
        not_executable.write_text("#!/bin/sh\n")
        not_executable.chmod(0o644)
        monkeypatch.setattr(Git, "GIT_PYTHON_GIT_EXECUTABLE", str(not_executable))

        with pytest.raises(git_module._GitFailure, match="git executable was not found"):
            backend._run_network_git("ls-remote", cwd=str(tmp_path))
        with pytest.raises(WorkspaceError, match="git executable was not found"):
            backend._ensure_checkout_sync()

    def test_a_working_directory_that_is_gone_is_not_reported_as_a_missing_git(self, backend, tmp_path):
        with pytest.raises(FileNotFoundError, match="gone"):
            backend._run_network_git("ls-remote", cwd=str(tmp_path / "gone"))

    async def test_a_write_leaves_no_temporary_file_for_git_to_pick_up(self, backend, remote):
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert _call_git("status", "--porcelain", "-uall", cwd=Path(root)) == ""
        assert _list_files_in_head(remote) == {"note.md"}
        assert [name for name in os.listdir(Path(root) / ".git") if name.startswith("airflow-write-")] == []

    async def test_a_write_that_cannot_be_moved_into_place_keeps_the_old_note(self, backend, remote):
        root = await backend.working_dir()
        before = sorted(os.listdir(Path(root) / ".git"))

        replace = mock.create_autospec(os.replace, side_effect=OSError("disk full"))
        with _patch_os_of_the_backend(replace=replace):
            with pytest.raises(OSError, match="disk full"):
                await backend.write_bytes(f"{root}/MEMORY.md", b"half a note")

        assert (Path(root) / "MEMORY.md").read_text() == INITIAL
        assert sorted(os.listdir(Path(root) / ".git")) == before
        assert _get_head(root) == _get_tip(remote)


class _LockSpy:
    """Stands in for the lock of ``run_blocking``, and tells when a caller had to wait for it."""

    def __init__(self, waited: threading.Event) -> None:
        self._lock = threading.Lock()
        self.waited = waited

    def __enter__(self):
        if not self._lock.acquire(blocking=False):
            self.waited.set()
            self._lock.acquire()
        return self

    def __exit__(self, *exc_info):
        self._lock.release()


@contextlib.contextmanager
def _spy_on_blocking_lock(waited: threading.Event):
    with mock.patch.object(toolset_base, "_blocking_call_lock", _LockSpy(waited)):
        yield


@contextlib.contextmanager
def _pause_a_failing_write(point: str, root: str, *, push_succeeds: bool = False):
    """
    Hold a write of ``MEMORY.md`` at ``point`` until ``release`` is set.

    ``rollback``: git has deleted the note and is not done restoring it. ``push``: the new note is
    committed and on disk, and the push has not finished.
    """
    paused, release = threading.Event(), threading.Event()
    real_git, real_network = GitWorkspaceBackend._run_git, GitWorkspaceBackend._run_network_git

    def run_git(self, *args, **kwargs):
        if point == "rollback" and args[:3] == ("reset", "--quiet", "--hard"):
            os.unlink(f"{root}/MEMORY.md")
            paused.set()
            assert release.wait(60)
        return real_git(self, *args, **kwargs)

    def run_network_git(self, *args, **kwargs):
        if args[0] == "push":
            if point == "push":
                paused.set()
                assert release.wait(60)
            if not push_succeeds:
                raise git_module._GitFailure("the network is down")
        return real_network(self, *args, **kwargs)

    with (
        mock.patch.object(GitWorkspaceBackend, "_run_git", autospec=True, side_effect=run_git),
        mock.patch.object(
            GitWorkspaceBackend, "_run_network_git", autospec=True, side_effect=run_network_git
        ),
    ):
        try:
            yield paused, release
        finally:
            release.set()


async def _run_an_operation_during_a_write(backend, root, operation, point, *, push_succeeds=False):
    """Start ``operation`` while a write is held at ``point``, and return (write error or None, its result)."""
    waited = threading.Event()
    outcome: dict = {"error": None}
    finished: list = []

    async def write():
        try:
            await backend.write_bytes(f"{root}/MEMORY.md", NOTE.encode())
        except WorkspaceError as error:
            outcome["error"] = error

    async def operate():
        try:
            outcome["result"] = await operation()
        finally:
            # Also when the operation fails, so a read that did not wait fails the test at once.
            finished.append(True)
            waited.set()

    with (
        _spy_on_blocking_lock(waited),
        _pause_a_failing_write(point, root, push_succeeds=push_succeeds) as (
            paused,
            release,
        ),
    ):
        try:
            async with anyio.create_task_group() as group:
                group.start_soon(write)
                assert await anyio.to_thread.run_sync(paused.wait, 60)
                group.start_soon(operate)
                assert await anyio.to_thread.run_sync(waited.wait, 60)
                # The operation got as far as the lock and waits there, while the write is held.
                assert not finished
                release.set()
        finally:
            release.set()
            # The thread of the write cannot be interrupted; wait for it to leave the lock.
            await AirflowToolset.run_blocking(lambda: None)
    return outcome["error"], outcome["result"]


@pytest.mark.anyio
class TestAReadWaitsForAWriteInProgress:
    @pytest.mark.parametrize(
        ("point", "push_succeeds"),
        [
            pytest.param("rollback", False, id="rollback-half-done"),
            pytest.param("push", False, id="push-then-fails"),
            pytest.param("push", True, id="push-then-succeeds"),
        ],
    )
    @pytest.mark.parametrize("method", ["read_bytes", "stat", "list_dir", "exists"])
    async def test_it_sees_the_note_from_before_or_after_the_write(
        self, backend, method, point, push_succeeds
    ):
        root = await backend.working_dir()
        note = f"{root}/MEMORY.md"
        operations = {
            "read_bytes": lambda: backend.read_bytes(note),
            "stat": lambda: backend.stat(note),
            "list_dir": lambda: backend.list_dir(root),
            "exists": lambda: backend.exists(note),
        }

        error, result = await _run_an_operation_during_a_write(
            backend, root, operations[method], point, push_succeeds=push_succeeds
        )

        content = NOTE if push_succeeds else INITIAL
        assert (error is None) == push_succeeds
        expected = {
            "read_bytes": lambda: result == content.encode(),
            "stat": lambda: result.size == len(content.encode()) and not result.is_dir,
            "list_dir": lambda: [entry.name for entry in result] == ["MEMORY.md"],
            "exists": lambda: result is True,
        }
        assert expected[method](), result

    @pytest.mark.parametrize("method", ["make_dir", "realpath"])
    async def test_a_directory_made_or_a_path_resolved_waits_too(self, backend, method):
        root = await backend.working_dir()
        operations = {
            "make_dir": lambda: backend.make_dir(f"{root}/topics"),
            "realpath": lambda: backend.realpath(f"{root}/MEMORY.md"),
        }

        error, result = await _run_an_operation_during_a_write(backend, root, operations[method], "push")

        assert error is not None
        if method == "make_dir":
            assert (Path(root) / "topics").is_dir()
        else:
            assert result == f"{root}/MEMORY.md"

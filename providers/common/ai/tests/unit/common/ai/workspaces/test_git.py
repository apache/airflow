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
import json
import os
import pickle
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
from airflow.providers.common.ai.utils.toolset_base import AirflowToolset
from airflow.providers.common.ai.workspaces import git as git_module
from airflow.providers.common.ai.workspaces.git import _NETWORK_TIMEOUT, _OPERATIONS_FILE, GitWorkspace

try:
    from pydantic_ai_harness.memory import FileStore, Memory, MemoryConflictError, MemoryOperation
    from pydantic_ai_harness.memory._file import _OPERATIONS_NAME
except ImportError:
    FileStore = Memory = MemoryConflictError = MemoryOperation = _OPERATIONS_NAME = None  # type: ignore[assignment,misc]

git = pytest.importorskip("git")
Git = git.Git
GitCommandError = git.GitCommandError

requires_harness = pytest.mark.skipif(FileStore is None, reason="pydantic-ai-harness is not installed")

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


def _git(*args: str | Path, cwd: Path | None = None) -> str:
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
        _git("clone", "--quiet", remote, work)
    for name, content in files.items():
        (work / name).parent.mkdir(parents=True, exist_ok=True)
        (work / name).write_text(content)
    for name, target in (links or {}).items():
        (work / name).symlink_to(target)
    _git("add", "--all", cwd=work)
    for name in gitlinks:
        _git("update-index", "--add", "--cacheinfo", f"160000,{'1' * 40},{name}", cwd=work)
    _git(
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
    _git("push", "--quiet", "origin", "HEAD:refs/heads/main", cwd=work)


@pytest.fixture
def remote(tmp_path) -> Path:
    """A bare repository with ``main``, holding ``MEMORY.md``. Bare so that pushing to ``main`` is allowed."""
    bare = tmp_path / "remote.git"
    _git("init", "--quiet", "--bare", "--initial-branch=main", bare)
    _seed(bare, tmp_path / "seed", {"MEMORY.md": INITIAL})
    return bare


@pytest.fixture
def remote_url(remote) -> str:
    # file://, not a plain path: git ignores --depth for a local path, so only a url gives a shallow checkout.
    return f"file://{remote}"


@pytest.fixture
def backend(remote_url) -> GitWorkspace:
    return GitWorkspace(remote_url)


def _tip(remote: Path, ref: str = "main") -> str:
    return _git("--git-dir", remote, "rev-parse", ref)


def _count(remote: Path, ref: str = "main") -> int:
    return int(_git("--git-dir", remote, "rev-list", "--count", ref))


def _files_in_head(remote: Path, ref: str = "main") -> set[str]:
    return set(
        _git("--git-dir", remote, "diff-tree", "--no-commit-id", "--name-only", "-r", ref).splitlines()
    )


def _message(remote: Path, ref: str = "main") -> str:
    return _git("--git-dir", remote, "log", "-1", "--format=%B", ref)


def _show(remote: Path, path: str, ref: str = "main") -> str:
    return _git("--git-dir", remote, "show", f"{ref}:{path}")


def _head(root: str) -> str:
    return _git("rev-parse", "HEAD", cwd=Path(root))


def _task_instance(**overrides):
    values = {
        "dag_id": "memory_dag",
        "task_id": "remember",
        "run_id": "manual__2026-01-01T00:00:00+00:00",
        "map_index": -1,
        "try_number": 2,
    }
    return SimpleNamespace(**{**values, **overrides})


class TestGitWorkspaceConformance(WorkspaceBackendSuite):
    @pytest.fixture
    def backend(self, remote_url):
        return GitWorkspace(remote_url)

    @pytest.fixture
    def has_real_posix_shell(self):
        return False


@requires_harness
@pytest.mark.anyio
class TestOneCommitPerWrite:
    async def test_a_write_is_one_commit_with_its_receipt(self, backend, remote):
        store = FileStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        before = _count(remote)

        with mock.patch(CONTEXT, autospec=True, return_value={"ti": _task_instance()}):
            await store.write(
                "MEMORY.md",
                NOTE,
                expected_version=existing.version,
                operation=MemoryOperation("op-1", "fp-1"),
            )

        assert _count(remote) == before + 1
        assert _files_in_head(remote) == {"MEMORY.md", _OPERATIONS_FILE}
        assert _show(remote, "MEMORY.md") == NOTE.strip()
        assert _message(remote) == (
            "Update agent memory: MEMORY.md\n"
            "\n"
            "Airflow-Dag-Id: memory_dag\n"
            "Airflow-Task-Id: remember\n"
            "Airflow-Run-Id: manual__2026-01-01T00:00:00+00:00\n"
            "Airflow-Try-Number: 2"
        )
        assert _git("--git-dir", remote, "log", "-1", "--format=%an <%ae> | %cn <%ce>") == (
            "Airflow <airflow@localhost> | Airflow <airflow@localhost>"
        )

    async def test_map_index_is_a_trailer_only_for_a_mapped_task(self, backend, remote):
        store = FileStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)

        with mock.patch(CONTEXT, autospec=True, return_value={"ti": _task_instance(map_index=3)}):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert (
            _git("--git-dir", remote, "log", "-1", "--format=%(trailers:key=Airflow-Map-Index,valueonly)")
            == "3"
        )

    async def test_there_are_no_trailers_outside_a_task(self, backend, remote):
        store = FileStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)

        with mock.patch(CONTEXT, autospec=True, side_effect=RuntimeError("no context")):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _message(remote) == "Update agent memory: MEMORY.md"

    async def test_a_run_id_cannot_forge_a_trailer(self, backend, remote):
        store = FileStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        ti = _task_instance(run_id="run\nAirflow-Dag-Id: forged\r\nAirflow-Task-Id: forged")

        with mock.patch(CONTEXT, autospec=True, return_value={"ti": ti}):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _git(
            "--git-dir", remote, "log", "-1", "--format=%(trailers:key=Airflow-Dag-Id,valueonly)"
        ) == ("memory_dag")
        assert _git(
            "--git-dir", remote, "log", "-1", "--format=%(trailers:key=Airflow-Task-Id,valueonly)"
        ) == ("remember")

    async def test_the_author_can_be_set(self, remote_url, remote):
        backend = GitWorkspace(remote_url, author_name="Agent Memory", author_email="memory@example.com")
        store = FileStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)

        await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _git("--git-dir", remote, "log", "-1", "--format=%an <%ae> | %cn <%ce>") == (
            "Agent Memory <memory@example.com> | Agent Memory <memory@example.com>"
        )

    async def test_a_delete_is_a_commit_too(self, backend, remote):
        store = FileStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        before = _count(remote)

        with mock.patch(CONTEXT, autospec=True, side_effect=RuntimeError("no context")):
            await store.delete("MEMORY.md", expected_version=existing.version)

        assert _count(remote) == before + 1
        assert _message(remote) == "Delete agent memory: MEMORY.md"
        assert _git("--git-dir", remote, "ls-tree", "--name-only", "main") == ""

    async def test_writing_the_same_content_again_makes_no_commit(self, backend, remote):
        store = FileStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        written = await store.write("MEMORY.md", NOTE, expected_version=existing.version)
        before = _count(remote)

        await store.write("MEMORY.md", NOTE, expected_version=written.version)

        assert _count(remote) == before

    async def test_make_dir_makes_no_commit_and_a_read_makes_none_either(self, backend, remote):
        before = _count(remote)
        root = await backend.working_dir()

        await backend.make_dir(f"{root}/topics")
        await backend.read_bytes(f"{root}/MEMORY.md")
        await backend.list_dir(root)

        assert _count(remote) == before

    async def test_a_receipt_alone_is_not_committed(self, backend, remote):
        before = _count(remote)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/{_OPERATIONS_FILE}", b"[]")

        assert _count(remote) == before


@requires_harness
@pytest.mark.anyio
class TestMemoryAcrossCheckouts:
    async def test_a_new_checkout_reads_what_the_first_one_wrote(self, remote_url):
        first = FileStore(".", workspace=GitWorkspace(remote_url))
        existing = await first.read("MEMORY.md", max_chars=1000)
        await first.write("MEMORY.md", NOTE, expected_version=existing.version)

        second = FileStore(".", workspace=GitWorkspace(remote_url))
        found = await second.read("MEMORY.md", max_chars=1000)

        assert found is not None
        assert found.content == NOTE
        assert await second.list_paths("", limit=10) == ["MEMORY.md"]

    async def test_a_write_pushed_before_the_journal_recorded_it_is_replayed(self, remote_url, remote):
        operation = MemoryOperation("op-1", "fp-1")
        first = FileStore(".", workspace=GitWorkspace(remote_url))
        existing = await first.read("MEMORY.md", max_chars=1000)
        await first.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)
        before = _count(remote)

        second = FileStore(".", workspace=GitWorkspace(remote_url))
        replayed = await second.get_operation(operation)
        again = await second.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)

        assert replayed is not None
        assert replayed.replayed
        assert again.replayed
        assert _count(remote) == before
        assert _show(remote, "MEMORY.md") == NOTE.strip()

    async def test_a_write_whose_push_never_happened_is_applied_again(self, remote_url, remote):
        operation = MemoryOperation("op-1", "fp-1")
        backend = GitWorkspace(remote_url)
        store = FileStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        tip = _tip(remote)
        real = GitWorkspace._network

        def fail_push(self, *args):
            if args[0] == "push":
                raise git_module._GitFailure("the network is down")
            return real(self, *args)

        with mock.patch.object(GitWorkspace, "_network", autospec=True, side_effect=fail_push):
            with pytest.raises(WorkspaceError):
                await store.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)

        assert _tip(remote) == tip
        second = FileStore(".", workspace=GitWorkspace(remote_url))
        assert await second.get_operation(operation) is None
        applied = await second.write(
            "MEMORY.md", NOTE, expected_version=existing.version, operation=operation
        )
        assert not applied.replayed
        assert _count(remote) == 2
        assert _show(remote, "MEMORY.md") == NOTE.strip()


def _writer(line: str):
    def model(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if any(isinstance(part, ToolReturnPart) for message in messages for part in message.parts):
            return ModelResponse(parts=[TextPart("noted")])
        return ModelResponse(parts=[ToolCallPart("write_memory", {"content": line})])

    return model


def _tool_returns(result) -> list[ToolReturnPart]:
    return [
        part
        for message in result.all_messages()
        for part in message.parts
        if isinstance(part, ToolReturnPart)
    ]


@requires_harness
@pytest.mark.anyio
class TestRejectedPush:
    async def test_a_push_that_is_not_a_fast_forward_follows_the_remote_and_conflicts(
        self, remote_url, remote
    ):
        first, second = GitWorkspace(remote_url), GitWorkspace(remote_url)
        store_first, store_second = FileStore(".", workspace=first), FileStore(".", workspace=second)
        root = await second.working_dir()
        existing = await store_first.read("MEMORY.md", max_chars=1000)
        await store_first.write("MEMORY.md", "from first\n", expected_version=existing.version)

        with pytest.raises(MemoryConflictError):
            await store_second.write("MEMORY.md", "from second\n", expected_version=existing.version)

        assert _head(root) == _tip(remote)
        assert _show(remote, "MEMORY.md") == "from first"
        assert (Path(root) / "MEMORY.md").read_text() == "from first\n"

    async def test_an_agent_applies_its_edit_again_on_top_of_the_other_writers(self, remote_url, remote):
        first, second = GitWorkspace(remote_url), GitWorkspace(remote_url)
        await second.working_dir()
        agent_first = Agent(
            FunctionModel(_writer("note from the first agent")),
            capabilities=[Memory(FileStore(".", workspace=first))],
        )
        agent_second = Agent(
            FunctionModel(_writer("note from the second agent")),
            capabilities=[Memory(FileStore(".", workspace=second))],
        )

        await agent_first.run("remember")
        result = await agent_second.run("remember")

        # The Memory capability keeps the notes of an agent in a directory named after it, "main" by default.
        content = _show(remote, "main/MEMORY.md")
        assert "note from the first agent" in content
        assert "note from the second agent" in content
        assert "<<<<<<<" not in content
        assert [part.outcome for part in _tool_returns(result)] == ["success"]

    async def test_another_rejection_is_not_retried(self, remote_url, remote):
        hook = remote / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\necho 'pushes are closed' >&2\nexit 1\n")
        hook.chmod(hook.stat().st_mode | stat.S_IXUSR)
        backend = GitWorkspace(remote_url)
        store = FileStore(".", workspace=backend)
        root = await backend.working_dir()
        tip = _tip(remote)
        existing = await store.read("MEMORY.md", max_chars=1000)

        with pytest.raises(WorkspaceError):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _tip(remote) == tip
        assert _head(root) == tip
        assert (Path(root) / "MEMORY.md").read_text() == INITIAL

    async def test_an_agent_sees_a_failed_tool_and_does_not_retry_sixteen_times(self, remote_url, remote):
        hook = remote / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(hook.stat().st_mode | stat.S_IXUSR)
        agent = Agent(
            FunctionModel(_writer("a note")),
            capabilities=[Memory(FileStore(".", workspace=GitWorkspace(remote_url)))],
        )
        real = GitWorkspace._network
        pushes = []

        def count_pushes(self, *args):
            if args[0] == "push":
                pushes.append(args)
            return real(self, *args)

        with mock.patch.object(GitWorkspace, "_network", autospec=True, side_effect=count_pushes):
            result = await agent.run("remember")

        assert len(pushes) == 1
        assert [part.outcome for part in _tool_returns(result)] == ["failed"]

    async def test_a_network_failure_rolls_back_and_the_next_write_recovers(
        self, remote_url, remote, tmp_path
    ):
        backend = GitWorkspace(remote_url)
        store = FileStore(".", workspace=backend)
        root = await backend.working_dir()
        tip = _tip(remote)
        existing = await store.read("MEMORY.md", max_chars=1000)
        moved = tmp_path / "moved.git"
        remote.rename(moved)

        with pytest.raises(WorkspaceError):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version)

        assert _git("log", f"{tip}..HEAD", "--format=%H", cwd=Path(root)) == ""
        assert (Path(root) / "MEMORY.md").read_text() == INITIAL
        moved.rename(remote)
        await store.write("MEMORY.md", NOTE, expected_version=existing.version)
        assert _show(remote, "MEMORY.md") == NOTE.strip()

    async def test_a_cancelled_write_leaves_no_commit_that_was_not_pushed(self, remote_url, remote):
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()
        started, release = threading.Event(), threading.Event()
        real = GitWorkspace._network

        def hold_push(self, *args):
            if args[0] == "push":
                started.set()
                assert release.wait(60)
            return real(self, *args)

        with mock.patch.object(GitWorkspace, "_network", autospec=True, side_effect=hold_push):
            async with anyio.create_task_group() as group:

                async def write():
                    await backend.write_bytes(f"{root}/topics.md", b"cancelled\n")

                group.start_soon(write)
                assert await anyio.to_thread.run_sync(started.wait, 60)
                group.cancel_scope.cancel()
            release.set()
            # The thread cannot be interrupted; wait for it to leave the process-wide lock.
            await AirflowToolset.run_blocking(lambda: None)

        assert _head(root) == _tip(remote)
        assert _show(remote, "topics.md") == "cancelled"


@pytest.mark.anyio
class TestCredentials:
    @pytest.fixture
    def connection(self, monkeypatch):
        extra = {
            "conn_type": "git",
            "login": "bot",
            "password": SECRET,
            "host": "https://example.invalid/memory.git",
        }
        monkeypatch.setenv(f"AIRFLOW_CONN_{CONN_ID.upper()}", json.dumps(extra))

    async def test_a_failed_clone_does_not_show_the_token(self, connection, scratch):
        backend = GitWorkspace("https://example.invalid/acme/memory.git", conn_id=CONN_ID)

        with pytest.raises(WorkspaceError) as caught:
            await backend.working_dir()

        assert SECRET not in str(caught.value)
        assert caught.value.__cause__ is None
        assert "example.invalid" in str(caught.value)
        assert list(scratch.iterdir()) == []

    async def test_an_error_that_is_not_a_git_failure_while_cloning_shows_only_its_type(self, scratch):
        backend = GitWorkspace("https://example.invalid/acme/memory.git")

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with mock.patch.object(
                GitWorkspace, "_create_checkout", autospec=True, side_effect=RuntimeError(f"401 for {SECRET}")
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

        backend = GitWorkspace("https://example.invalid/acme/memory.git")

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with mock.patch.object(
                GitWorkspace,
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
        backend = GitWorkspace("https://example.invalid/acme/memory.git")

        with mock.patch.object(
            GitWorkspace, "_create_checkout", autospec=True, side_effect=ValueError("bad branch")
        ):
            with pytest.raises(ValueError, match="bad branch"):
                await backend.working_dir()

    async def test_the_token_of_the_provider_is_registered_for_masking(self, remote_url):
        backend = GitWorkspace(remote_url, conn_id=CONN_ID)

        @contextlib.contextmanager
        def configure_hook_env():
            yield

        # The installation token of a GitHub App is minted inside configure_hook_env.
        backend._hook = SimpleNamespace(
            repo_url=remote_url,
            auth_token=SECRET,
            env={"AIRFLOW_GIT_TOKEN": SECRET},
            configure_hook_env=configure_hook_env,
        )

        with mock.patch.object(git_module, "mask_secret", autospec=True) as mask_secret:
            with backend._network_env() as env:
                assert env == {"AIRFLOW_GIT_TOKEN": SECRET}

        mask_secret.assert_called_once_with(SECRET)

    async def test_a_connection_is_looked_up_for_a_local_remote_and_nothing_leaks(
        self, connection, remote_url, remote
    ):
        backend = GitWorkspace(remote_url, conn_id=CONN_ID)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert SECRET not in (Path(root) / ".git" / "config").read_text()
        assert _git("config", "--get", "remote.origin.url", cwd=Path(root)) == remote_url
        assert SECRET not in _git("--git-dir", remote, "log", "--format=%an %ae %cn %ce %B")
        assert _show(remote, "note.md") == "a note"

    def test_the_token_and_the_provider_url_are_taken_out_of_a_message(self):
        backend = GitWorkspace("https://example.invalid/acme/memory.git", conn_id=CONN_ID)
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
            GitWorkspace(**kwargs)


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
        before = _count(remote)
        path = template.format(root=root)
        arguments = (path, b"data") if operation == "write_bytes" else (path,)

        with pytest.raises(ValueError, match=_REFUSED):
            await getattr(backend, operation)(*arguments)

        assert (Path(root) / ".git" / "config").read_text() == config
        assert not (Path(root) / "a").exists()
        assert not (Path(root) / ".gitignore").exists()
        assert _count(remote) == before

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
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()
        before = _count(remote)

        with pytest.raises(ValueError, match="resolves outside"):
            await backend.write_bytes(f"{root}/escape/pwned.md", b"data")
        with pytest.raises(ValueError, match="resolves outside"):
            await backend.read_bytes(f"{root}/escape/secret.txt")
        with pytest.raises(ValueError, match="resolves outside"):
            await backend.list_dir(f"{root}/escape")

        assert not (outside / "pwned.md").exists()
        assert _count(remote) == before

    async def test_a_symbolic_link_inside_the_checkout_is_written_through(self, tmp_path, remote, remote_url):
        _seed(remote, tmp_path / "seed", {"real.md": "old\n"}, links={"link.md": Path("real.md")})
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/link.md", b"new\n")

        assert _show(remote, "real.md") == "new"
        assert _files_in_head(remote) == {"real.md"}

    async def test_the_git_directory_is_not_listed(self, backend):
        root = await backend.working_dir()

        names = [entry.name for entry in await backend.list_dir(root)]

        assert names == ["MEMORY.md"]

    @pytest.mark.parametrize("branch", ["a..b", "a b", "a~1", "ends.lock", "a[b"])
    async def test_an_invalid_branch_name_is_refused(self, remote_url, scratch, branch):
        with pytest.raises(ValueError, match="not a valid branch name"):
            await GitWorkspace(remote_url, branch=branch).working_dir()

        assert list(scratch.iterdir()) == []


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
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()
        (Path(root) / "1").write_text("changed outside the backend\n")

        await backend.write_bytes(f"{root}/[1]", b"bracket\n")

        assert _files_in_head(remote) == {"[1]"}
        assert _show(remote, "1") == "one"
        assert _git("status", "--porcelain", cwd=Path(root)) == "M 1"


@pytest.mark.anyio
class TestBranches:
    async def test_a_missing_branch_is_not_created(self, remote_url, remote, scratch):
        refs = _git("--git-dir", remote, "for-each-ref")

        with pytest.raises(ValueError, match="does not exist"):
            await GitWorkspace(remote_url, branch="missing-branch").working_dir()

        assert _git("--git-dir", remote, "for-each-ref") == refs
        assert list(scratch.iterdir()) == []

    async def test_an_empty_repository_is_refused(self, tmp_path):
        empty = tmp_path / "empty.git"
        _git("init", "--quiet", "--bare", "--initial-branch=main", empty)

        with pytest.raises(ValueError, match="does not exist"):
            await GitWorkspace(f"file://{empty}").working_dir()

        assert _git("--git-dir", empty, "for-each-ref") == ""

    async def test_a_push_branch_is_created_from_the_branch_and_leaves_it_alone(self, remote_url, remote):
        main_tip = _tip(remote)
        backend = GitWorkspace(remote_url, push_branch="agent-memory-proposals")
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/proposal.md", b"a proposal\n")

        assert _tip(remote) == main_tip
        assert _tip(remote, "agent-memory-proposals~1") == main_tip
        assert _show(remote, "proposal.md", "agent-memory-proposals") == "a proposal"

    async def test_a_checkout_starts_from_the_push_branch_when_it_exists(self, remote_url):
        first = GitWorkspace(remote_url, push_branch="agent-memory-proposals")
        await first.write_bytes(f"{await first.working_dir()}/proposal.md", b"a proposal\n")

        continuing = GitWorkspace(remote_url, push_branch="agent-memory-proposals")
        reading_main = GitWorkspace(remote_url)

        assert await continuing.exists(f"{await continuing.working_dir()}/proposal.md")
        assert not await reading_main.exists(f"{await reading_main.working_dir()}/proposal.md")


class TestConstruction:
    def test_building_one_does_no_io(self, remote_url):
        with (
            mock.patch("git.Repo", autospec=True) as repo,
            mock.patch("airflow.providers.git.hooks.git.GitHook", autospec=True) as hook,
            mock.patch("tempfile.mkdtemp", autospec=True) as mkdtemp,
        ):
            GitWorkspace(remote_url, push_branch="proposals", conn_id="git_default")

        repo.assert_not_called()
        hook.assert_not_called()
        mkdtemp.assert_not_called()

    def test_ref_and_repr(self):
        backend = GitWorkspace("https://github.com/acme/memory.git", branch="main", conn_id="git_default")

        assert backend.ref == WorkspaceRef(
            provider="airflow-git", id="https://github.com/acme/memory.git#main"
        )
        assert (
            repr(backend)
            == "GitWorkspace('https://github.com/acme/memory.git', branch='main', conn_id='git_default')"
        )
        assert repr(GitWorkspace("https://github.com/acme/memory.git", push_branch="p")) == (
            "GitWorkspace('https://github.com/acme/memory.git', branch='main', push_branch='p')"
        )

    def test_network_commands_have_a_time_limit(self):
        backend = GitWorkspace("https://github.com/acme/memory.git")

        with mock.patch.object(GitWorkspace, "_git", autospec=True, return_value="") as git:
            backend._network("push", "origin")

        git.assert_called_once_with(backend, "push", "origin", env={}, timeout=_NETWORK_TIMEOUT)

    def test_survives_copy_and_pickle(self):
        backend = GitWorkspace("https://github.com/acme/memory.git", push_branch="p", conn_id="git_default")

        for clone in (copy.deepcopy(backend), pickle.loads(pickle.dumps(backend))):
            assert repr(clone) == repr(backend)
            assert clone.ref == backend.ref

    @requires_harness
    def test_agent_operator_with_memory_can_be_deep_copied(self):
        backend = GitWorkspace("https://github.com/acme/memory.git", conn_id="git_default")
        operator = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            capabilities=[Memory(FileStore(".", workspace=backend))],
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

    async def test_a_copy_makes_a_checkout_of_its_own(self, backend, scratch):
        await backend.working_dir()
        clone = pickle.loads(pickle.dumps(backend))

        await clone.working_dir()
        assert len(list(scratch.iterdir())) == 2
        del clone
        gc.collect()

        assert len(list(scratch.iterdir())) == 1

    async def test_the_checkout_is_removed_when_the_backend_is_collected(self, remote_url, scratch):
        backend = GitWorkspace(remote_url)
        await backend.working_dir()
        assert len(list(scratch.iterdir())) == 1

        del backend
        gc.collect()

        assert list(scratch.iterdir()) == []


@requires_harness
class TestHarnessContract:
    def test_the_receipt_file_name_is_the_one_the_harness_uses(self):
        # The backend commits FileStore's receipts with the file they describe. If the harness renames its
        # sidecar file, update _OPERATIONS_FILE in workspaces/git.py.
        assert _OPERATIONS_FILE == _OPERATIONS_NAME


def _hooks_path_configured(root: str) -> bool:
    found = subprocess.run(
        ["git", "config", "--get", "core.hooksPath"], cwd=root, capture_output=True, text=True, check=False
    )
    return found.returncode == 0


def _hook_pid(pid_file: Path) -> int | None:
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


def _receipt_prefix(directory: str) -> str:
    return "" if directory == "." else f"{directory}/"


@requires_harness
@pytest.mark.anyio
class TestReceiptsInNestedDirectories:
    """FileStore keeps its receipts in its own directory, while Memory puts the notes in a subdirectory."""

    @pytest.mark.parametrize("directory", [".", "memory"])
    async def test_the_receipt_is_committed_with_a_note_in_a_subdirectory(
        self, remote_url, remote, directory
    ):
        store = FileStore(directory, workspace=GitWorkspace(remote_url))
        prefix = _receipt_prefix(directory)

        await store.write(
            "main/MEMORY.md", NOTE, expected_version=None, operation=MemoryOperation("op-1", "fp-1")
        )

        assert _files_in_head(remote) == {f"{prefix}main/MEMORY.md", f"{prefix}{_OPERATIONS_FILE}"}

    @pytest.mark.parametrize("directory", [".", "memory"])
    async def test_a_write_in_a_subdirectory_is_replayed_in_a_new_checkout(
        self, remote_url, remote, directory
    ):
        operation = MemoryOperation("op-1", "fp-1")
        first = FileStore(directory, workspace=GitWorkspace(remote_url))
        await first.write("main/MEMORY.md", NOTE, expected_version=None, operation=operation)
        before = _count(remote)

        second = FileStore(directory, workspace=GitWorkspace(remote_url))
        replayed = await second.get_operation(operation)
        again = await second.write("main/MEMORY.md", NOTE, expected_version=None, operation=operation)

        assert replayed is not None
        assert replayed.replayed
        assert again.replayed
        assert _count(remote) == before
        assert _show(remote, f"{_receipt_prefix(directory)}main/MEMORY.md") == NOTE.strip()

    async def test_a_delete_in_a_subdirectory_is_committed_with_the_receipt(self, remote_url, remote):
        store = FileStore(".", workspace=GitWorkspace(remote_url))
        written = await store.write(
            "main/MEMORY.md", NOTE, expected_version=None, operation=MemoryOperation("op-1", "fp-1")
        )

        await store.delete(
            "main/MEMORY.md", expected_version=written.version, operation=MemoryOperation("op-2", "fp-2")
        )

        assert _files_in_head(remote) == {"main/MEMORY.md", _OPERATIONS_FILE}
        assert _message(remote).startswith("Delete agent memory: main/MEMORY.md")

    async def test_an_agent_with_memory_commits_its_receipt(self, remote_url, remote):
        agent = Agent(
            FunctionModel(_writer("a note from the agent")),
            capabilities=[Memory(FileStore(".", workspace=GitWorkspace(remote_url)))],
        )

        await agent.run("remember")

        assert _files_in_head(remote) == {"main/MEMORY.md", _OPERATIONS_FILE}


@pytest.mark.anyio
class TestAFailedWriteLeavesNothingBehind:
    async def _assert_clean_and_next_write_is_alone(self, backend, remote, root, failed: str, next_name: str):
        assert _head(root) == _tip(remote)
        assert _git("status", "--porcelain", cwd=Path(root)) == ""
        assert not await backend.exists(f"{root}/{failed}")
        before = _count(remote)

        await backend.write_bytes(f"{root}/{next_name}", b"fine\n")

        assert _count(remote) == before + 1
        assert _files_in_head(remote) == {next_name}
        assert _git("--git-dir", remote, "ls-tree", "-r", "--name-only", "main").split() == sorted(
            ["MEMORY.md", next_name]
        )

    async def test_an_error_while_building_the_commit_message(self, backend, remote):
        root = await backend.working_dir()

        with mock.patch.object(GitWorkspace, "_commit_message", autospec=True, side_effect=KeyError("ti")):
            with pytest.raises(WorkspaceError, match="KeyError"):
                await backend.write_bytes(f"{root}/a.md", b"lost\n")

        await self._assert_clean_and_next_write_is_alone(backend, remote, root, "a.md", "b.md")

    async def test_an_error_other_than_a_git_failure_while_pushing(self, backend, remote):
        root = await backend.working_dir()
        real = GitWorkspace._network

        def fail_push(self, *args):
            if args[0] == "push":
                raise RuntimeError("GithubException: 502")
            return real(self, *args)

        with mock.patch.object(GitWorkspace, "_network", autospec=True, side_effect=fail_push):
            with pytest.raises(WorkspaceError, match="RuntimeError") as caught:
                await backend.write_bytes(f"{root}/a.md", b"lost\n")

        assert "GithubException" not in str(caught.value)
        assert caught.value.__cause__ is None
        assert caught.value.__context__ is None
        await self._assert_clean_and_next_write_is_alone(backend, remote, root, "a.md", "b.md")

    def test_an_interrupt_while_pushing_rolls_back_and_is_raised_unchanged(self, backend, remote):
        root = backend._ensure_checkout_sync()
        real = GitWorkspace._network

        def interrupt(self, *args):
            if args[0] == "push":
                raise KeyboardInterrupt
            return real(self, *args)

        with mock.patch.object(GitWorkspace, "_network", autospec=True, side_effect=interrupt):
            with pytest.raises(KeyboardInterrupt):
                backend._write_bytes_sync(f"{root}/a.md", b"lost\n")

        assert _head(root) == _tip(remote)
        assert _git("status", "--porcelain", cwd=Path(root)) == ""
        assert not (Path(root) / "a.md").exists()

    async def test_a_file_git_refuses_to_stage_is_not_left_visible(self, tmp_path, remote, remote_url):
        _seed(remote, tmp_path / "seed", {}, gitlinks=("sub",))
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        with pytest.raises(WorkspaceError):
            await backend.write_bytes(f"{root}/sub/note.md", b"hi\n")

        assert not await backend.exists(f"{root}/sub/note.md")
        assert _git("status", "--porcelain", "-uall", cwd=Path(root)) == ""
        assert _head(root) == _tip(remote)

    async def test_the_text_of_an_error_that_is_not_a_git_failure_does_not_reach_the_model(
        self, backend, remote
    ):
        root = await backend.working_dir()
        real = GitWorkspace._network

        def fail_push(self, *args):
            if args[0] == "push":
                raise RuntimeError(f"401 for token {SECRET}")
            return real(self, *args)

        with mock.patch.object(git_module, "log", autospec=True) as log:
            with mock.patch.object(GitWorkspace, "_network", autospec=True, side_effect=fail_push):
                with pytest.raises(WorkspaceError) as caught:
                    await backend.write_bytes(f"{root}/a.md", b"lost\n")

        assert SECRET not in str(caught.value)
        assert "RuntimeError" in str(caught.value)
        # The detail is kept for the operator, at debug level.
        log.debug.assert_called_once()
        assert SECRET in str(log.debug.call_args.kwargs["exc_info"])

    async def test_a_tracked_note_is_kept_when_git_cannot_say_whether_it_is_tracked(self, backend, remote):
        root = await backend.working_dir()
        real_network = GitWorkspace._network
        real_git = GitWorkspace._git

        def fail_push(self, *args):
            if args[0] == "push":
                raise RuntimeError("boom")
            return real_network(self, *args)

        def fail_listing(self, *args, **kwargs):
            if args[0] == "ls-files":
                raise git_module._GitFailure("index.lock exists")
            return real_git(self, *args, **kwargs)

        with mock.patch.object(GitWorkspace, "_network", autospec=True, side_effect=fail_push):
            with mock.patch.object(GitWorkspace, "_git", autospec=True, side_effect=fail_listing):
                with pytest.raises(WorkspaceError):
                    await backend.write_bytes(f"{root}/MEMORY.md", b"lost\n")

        fresh_root = await backend.working_dir()
        assert await backend.read_bytes(f"{fresh_root}/MEMORY.md") == INITIAL.encode()
        assert _show(remote, "MEMORY.md") == INITIAL.strip()


@requires_harness
@pytest.mark.anyio
class TestAPushThatLandedButWasReportedAsFailed:
    async def test_the_same_write_is_recognised_as_done_afterwards(self, remote_url, remote, monkeypatch):
        # Two commits of the same content, parent and time would be one commit, and the second push a no-op.
        monkeypatch.setenv("GIT_AUTHOR_DATE", "2026-01-01T00:00:00Z")
        monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-01-01T00:00:00Z")
        operation = MemoryOperation("op-1", "fp-1")
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()
        store = FileStore(".", workspace=backend)
        existing = await store.read("MEMORY.md", max_chars=1000)
        old_tip = _tip(remote)
        real = GitWorkspace._network

        def push_then_time_out(self, *args):
            output = real(self, *args)
            if args[0] == "push":
                raise git_module._GitFailure("timed out")
            return output

        with mock.patch.object(GitWorkspace, "_network", autospec=True, side_effect=push_then_time_out):
            with pytest.raises(WorkspaceError):
                await store.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)

        assert _head(root) == old_tip
        assert _tip(remote) != old_tip
        assert _show(remote, "MEMORY.md") == NOTE.strip()

        monkeypatch.setenv("GIT_AUTHOR_DATE", "2026-01-02T00:00:00Z")
        monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-01-02T00:00:00Z")
        # The checkout is behind the remote, so this write is refused as a conflict and the checkout catches up.
        with pytest.raises(MemoryConflictError):
            await store.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)
        again = await store.write("MEMORY.md", NOTE, expected_version=existing.version, operation=operation)

        assert again.replayed
        assert _count(remote) == 2
        assert _show(remote, "MEMORY.md").count(NOTE.strip()) == 1


@pytest.mark.anyio
class TestAWriteThatDidNotChangeTheTrackedFile:
    async def test_a_change_to_another_tracked_path_is_not_reported_as_saved(self, backend, remote):
        root = await backend.working_dir()
        real = GitWorkspace._git

        def add_nothing(self, *args, **kwargs):
            if args[0] == "add":
                return ""
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspace, "_git", autospec=True, side_effect=add_nothing):
            with pytest.raises(WorkspaceError, match="MEMORY.md"):
                await backend.write_bytes(f"{root}/MEMORY.md", b"changed\n")

        assert _git("status", "--porcelain", cwd=Path(root)) == ""
        assert await backend.read_bytes(f"{root}/MEMORY.md") == INITIAL.encode()
        assert _count(remote) == 1

    async def test_writing_the_same_bytes_again_is_still_a_success(self, backend, remote):
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/MEMORY.md", INITIAL.encode())

        assert _count(remote) == 1


def _file_system_ignores_case(directory: Path) -> bool:
    probe = directory / "case-probe"
    probe.write_text("x")
    return (directory / "CASE-PROBE").exists()


def _folded(path: str) -> str:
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


@contextlib.contextmanager
def _ignoring_case():
    """Make a Linux file system look case-insensitive to the existence and identity checks of the backend."""
    real_lexists = os.path.lexists
    real_lstat = os.lstat
    with (
        mock.patch.object(
            git_module.os.path,
            "lexists",
            autospec=True,
            side_effect=lambda path, **kwargs: real_lexists(_folded(path), **kwargs),
        ),
        mock.patch.object(
            git_module.os,
            "lstat",
            autospec=True,
            side_effect=lambda path, **kwargs: real_lstat(_folded(path), **kwargs),
        ),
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
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        with _ignoring_case():
            with pytest.raises(WorkspaceError, match=f"'{tracked}' with other spelling"):
                await backend.write_bytes(f"{root}/{other}", b"new\n")

        assert (Path(root) / tracked).read_bytes() == b"old\n"
        assert _git("status", "--porcelain", cwd=Path(root)) == ""
        assert _count(remote) == 2

    @pytest.mark.parametrize(("tracked", "other"), _SPELLINGS)
    async def test_a_delete_under_another_spelling_is_refused_and_keeps_the_file(
        self, tmp_path, remote, remote_url, tracked, other
    ):
        _seed(remote, tmp_path / "seed", {tracked: "old\n"})
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        with _ignoring_case():
            with pytest.raises(WorkspaceError, match=f"'{tracked}' with other spelling"):
                await backend.remove(f"{root}/{other}")

        assert (Path(root) / tracked).read_bytes() == b"old\n"
        assert _git("status", "--porcelain", cwd=Path(root)) == ""
        assert _count(remote) == 2
        assert tracked in _git("--git-dir", remote, "ls-tree", "-r", "--name-only", "main").split()

    async def test_a_rollback_does_not_delete_a_file_found_under_another_spelling(
        self, tmp_path, remote, remote_url
    ):
        _seed(remote, tmp_path / "seed", {"notes.md": "old\n"})
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        with _ignoring_case():
            with mock.patch.object(git_module.os, "unlink", autospec=True) as unlink:
                backend._remove_if_untracked("Notes.md")

        unlink.assert_not_called()
        assert (Path(root) / "notes.md").exists()

    async def test_a_note_that_git_does_not_track_is_still_removed_by_a_rollback(self, backend):
        root = await backend.working_dir()
        (Path(root) / "stray.md").write_text("x")

        backend._remove_if_untracked("stray.md")

        assert not (Path(root) / "stray.md").exists()

    @pytest.mark.parametrize(("tracked", "other"), _SPELLINGS)
    async def test_on_this_file_system_the_other_spelling_is_refused_for_a_write_and_a_delete(
        self, tmp_path, remote, remote_url, tracked, other
    ):
        if not _file_system_ignores_case(tmp_path):
            pytest.skip("this file system tells names apart by case, so the two spellings are two files")
        _seed(remote, tmp_path / "seed", {tracked: "old\n"})
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        with pytest.raises(WorkspaceError, match=f"'{tracked}' with other spelling"):
            await backend.write_bytes(f"{root}/{other}", b"new\n")
        with pytest.raises(WorkspaceError, match=f"'{tracked}' with other spelling"):
            await backend.remove(f"{root}/{other}")

        assert await backend.read_bytes(f"{root}/{tracked}") == b"old\n"
        assert _git("status", "--porcelain", cwd=Path(root)) == ""
        assert _count(remote) == 2

    async def test_the_message_spells_the_names_so_that_two_unicode_forms_differ(
        self, tmp_path, remote, remote_url
    ):
        _seed(remote, tmp_path / "seed", {"\u00c9t\u00e9.md": "old\n"})
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        with _ignoring_case():
            with pytest.raises(WorkspaceError) as caught:
                await backend.write_bytes(f"{root}/\u00e9t\u00e9.md", b"new\n")

        message = str(caught.value)
        assert message.isascii()
        assert "\\xe9t\\xe9.md' is the existing '\\xc9t\\xe9.md' with other spelling" in message

    async def test_a_link_with_the_wrong_case_does_not_point_at_a_file_that_is_not_there(
        self, tmp_path, remote, remote_url
    ):
        if not _file_system_ignores_case(tmp_path):
            pytest.skip("this file system tells names apart by case, so Docs is not docs")
        _seed(remote, tmp_path / "seed", {"docs/a.md": "old\n"}, links={"alias": Path("Docs")})
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        with pytest.raises(WorkspaceError, match="with other spelling") as caught:
            await backend.write_bytes(f"{root}/alias/new.md", b"new\n")

        assert "docs/new.md" not in str(caught.value)

    async def test_git_keeps_the_names_as_they_are_on_disk(self, backend):
        root = await backend.working_dir()

        assert _git("config", "--get", "core.precomposeunicode", cwd=Path(root)) == "false"


def _file_system_ignores_unicode_form(directory: Path) -> bool:
    composed = unicodedata.normalize("NFC", "\u00e9t\u00e9-probe")
    (directory / composed).write_text("x")
    return (directory / unicodedata.normalize("NFD", composed)).exists()


def _file_system_keeps_unicode_form(directory: Path) -> bool:
    decomposed = unicodedata.normalize("NFD", "\u00e9t\u00e9-keep")
    (directory / decomposed).write_text("x")
    return decomposed in os.listdir(directory)


def _seed_names(remote: Path, work: Path, files: dict[str, str]) -> None:
    """
    Commit ``files`` with exactly these names, whatever the file system does to them.

    The names go into the index directly, so two names that this file system treats as one can both be
    committed, as a Linux machine would.
    """
    _git("clone", "--quiet", remote, work)
    # Git on macOS would otherwise turn a decomposed name into the composed one.
    _git("config", "core.precomposeunicode", "false", cwd=work)
    for index, (name, content) in enumerate(files.items()):
        blob = work / f"blob-{index}"
        blob.write_text(content)
        sha = _git("hash-object", "-w", blob, cwd=work)
        _git("update-index", "--add", "--cacheinfo", f"100644,{sha},{name}", cwd=work)
        blob.unlink()
    _git(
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
    _git("push", "--quiet", "origin", "HEAD:refs/heads/main", cwd=work)


def _names_in_head(remote: Path) -> list[str]:
    listing = _git("--git-dir", remote, "-c", "core.quotepath=false", "ls-tree", "-r", "--name-only", "main")
    return sorted(listing.splitlines())


@pytest.mark.anyio
class TestARemoteWithNamesThatCollide:
    async def test_a_checkout_that_is_not_clean_is_refused(self, remote_url, scratch):
        real = GitWorkspace._git

        def dirty(self, *args, **kwargs):
            if args[:2] == ("status", "--porcelain"):
                return " M README.md"
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspace, "_git", autospec=True, side_effect=dirty):
            with pytest.raises(WorkspaceError, match="names are the same on this file system") as caught:
                await GitWorkspace(remote_url).working_dir()

        assert "README.md" not in str(caught.value)
        assert caught.value.__cause__ is None
        assert list(scratch.iterdir()) == []

    async def test_a_clean_checkout_is_used(self, backend):
        root = await backend.working_dir()

        assert _git("status", "--porcelain", cwd=Path(root)) == ""

    async def test_names_that_differ_only_in_letter_case_are_refused_on_this_file_system(
        self, tmp_path, remote, remote_url, scratch
    ):
        if not _file_system_ignores_case(tmp_path):
            pytest.skip("this file system tells names apart by case, so the two names are two files")
        _seed_names(remote, tmp_path / "seed-names", {"README.md": "upper\n", "readme.md": "lower\n"})
        before = _tip(remote)

        with pytest.raises(WorkspaceError, match="names are the same on this file system"):
            await GitWorkspace(remote_url).working_dir()

        assert _tip(remote) == before
        assert {"README.md", "readme.md"} <= set(_names_in_head(remote))
        assert list(scratch.iterdir()) == []

    async def test_names_that_differ_only_in_letter_case_with_the_same_content_are_refused(
        self, tmp_path, remote, remote_url, scratch
    ):
        if not _file_system_ignores_case(tmp_path):
            pytest.skip("this file system tells names apart by case, so the two names are two files")
        _seed_names(remote, tmp_path / "seed-names", {"README.md": "same\n", "readme.md": "same\n"})
        before = _tip(remote)

        with pytest.raises(WorkspaceError, match="names are the same on this file system"):
            await GitWorkspace(remote_url).working_dir()

        assert _tip(remote) == before
        assert list(scratch.iterdir()) == []

    async def test_a_name_missing_from_the_listing_is_refused_on_any_file_system(
        self, tmp_path, remote, remote_url, scratch
    ):
        _seed_names(remote, tmp_path / "seed-names", {"README.md": "same\n", "readme.md": "same\n"})
        real_listdir = os.listdir

        def hide_lower(path="."):
            return [name for name in real_listdir(path) if name != "readme.md"]

        with (
            _ignoring_case(),
            mock.patch.object(git_module.os, "listdir", autospec=True, side_effect=hide_lower),
            pytest.raises(WorkspaceError, match="names are the same on this file system"),
        ):
            await GitWorkspace(remote_url).working_dir()

        assert list(scratch.iterdir()) == []

    def test_the_listing_of_a_directory_is_read_once(self, tmp_path):
        (tmp_path / "a.md").write_text("x")
        (tmp_path / "b.md").write_text("x")
        root = os.path.realpath(tmp_path)
        listings: dict[str, list[str]] = {}
        with mock.patch.object(git_module.os, "listdir", autospec=True, wraps=os.listdir) as listdir:
            for name in ("a.md", "b.md"):
                GitWorkspace._refuse_other_spelling(f"{root}/{name}", root, name, listings)

        assert listdir.call_count == 1

    async def test_two_unicode_forms_of_one_name_are_refused_on_this_file_system(
        self, tmp_path, remote, remote_url, scratch
    ):
        if not _file_system_ignores_unicode_form(tmp_path):
            pytest.skip("this file system tells the two Unicode forms of a name apart")
        composed = unicodedata.normalize("NFC", "\u00e9t\u00e9.md")
        decomposed = unicodedata.normalize("NFD", "\u00e9t\u00e9.md")
        _seed_names(remote, tmp_path / "seed-names", {composed: "composed\n", decomposed: "decomposed\n"})
        before = _tip(remote)

        with pytest.raises(WorkspaceError, match="names are the same on this file system"):
            await GitWorkspace(remote_url).working_dir()

        assert _tip(remote) == before
        assert {composed, decomposed} <= set(_names_in_head(remote))
        assert list(scratch.iterdir()) == []

    async def test_two_unicode_forms_with_the_same_content_are_refused_on_this_file_system(
        self, tmp_path, remote, remote_url, scratch
    ):
        if not _file_system_ignores_unicode_form(tmp_path):
            pytest.skip("this file system tells the two Unicode forms of a name apart")
        composed = unicodedata.normalize("NFC", "\u00e9t\u00e9.md")
        decomposed = unicodedata.normalize("NFD", "\u00e9t\u00e9.md")
        _seed_names(remote, tmp_path / "seed-names", {composed: "same\n", decomposed: "same\n"})
        before = _tip(remote)

        with pytest.raises(WorkspaceError, match="names are the same on this file system"):
            await GitWorkspace(remote_url).working_dir()

        assert _tip(remote) == before
        assert list(scratch.iterdir()) == []


@pytest.mark.anyio
class TestADecomposedName:
    async def test_a_write_with_the_same_spelling_updates_the_one_tracked_file(
        self, tmp_path, remote, remote_url
    ):
        if not _file_system_keeps_unicode_form(tmp_path):
            pytest.skip("this file system turns a decomposed name into a composed one")
        decomposed = unicodedata.normalize("NFD", "\u00e9t\u00e9.md")
        _seed_names(remote, tmp_path / "seed-names", {decomposed: "old\n"})
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/{decomposed}", b"new\n")

        assert [name for name in _names_in_head(remote) if name != "MEMORY.md"] == [decomposed]
        assert (
            _git("-c", "core.precomposeunicode=false", "--git-dir", remote, "show", f"main:{decomposed}")
            == "new"
        )
        assert _git("status", "--porcelain", cwd=Path(root)) == ""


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
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert _show(remote, "note.md") == "a note"
        assert not marker.exists()

    async def test_bytes_come_back_as_they_were_written_despite_eol_attributes(
        self, tmp_path, remote, remote_url
    ):
        _seed(remote, tmp_path / "seed", {".gitattributes": "* text eol=crlf\n"})
        first = GitWorkspace(remote_url)
        await first.write_bytes(f"{await first.working_dir()}/note.md", b"one\ntwo\n")

        second = GitWorkspace(remote_url)

        assert await second.read_bytes(f"{await second.working_dir()}/note.md") == b"one\ntwo\n"

    async def test_a_signing_setting_of_the_worker_does_not_block_writes(
        self, remote, remote_url, worker_config
    ):
        worker_config("[commit]\n\tgpgsign = true\n[gpg]\n\tprogram = /nonexistent/gpg\n")
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert _show(remote, "note.md") == "a note"


@pytest.mark.anyio
class TestNoVerifyCoversTheCommitAndPushHooks:
    """With ``core.hooksPath`` not set, ``--no-verify`` alone stops pre-commit, commit-msg and pre-push.

    The other hooks, such as post-commit, are stopped only by ``core.hooksPath``: ``TestRepositoryHooks``.
    """

    async def test_no_hook_runs_even_if_the_hooks_path_were_not_set(self, backend, remote, tmp_path):
        real = GitWorkspace._git

        def without_hooks_path(self, *args, **kwargs):
            if args[:2] == ("config", "core.hooksPath"):
                return ""
            return real(self, *args, **kwargs)

        with mock.patch.object(GitWorkspace, "_git", autospec=True, side_effect=without_hooks_path):
            root = await backend.working_dir()
            hooks = Path(root) / ".git" / "hooks"
            hooks.mkdir(exist_ok=True)
            for name in ("pre-commit", "commit-msg", "pre-push"):
                hook = hooks / name
                hook.write_text(f"#!/bin/sh\ntouch {tmp_path / name}\n")
                hook.chmod(hook.stat().st_mode | stat.S_IXUSR)

            await backend.write_bytes(f"{root}/note.md", b"a note\n")

        configured = _hooks_path_configured(root)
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

    async def test_a_git_error_that_names_the_token_is_scrubbed_and_the_environment_restored(
        self, connection, monkeypatch, scratch
    ):
        monkeypatch.delenv("AIRFLOW_GIT_TOKEN", raising=False)
        monkeypatch.delenv("GIT_CONFIG_COUNT", raising=False)
        backend = GitWorkspace("https://example.invalid/acme/memory.git", conn_id=CONN_ID)
        real = Git.execute
        seen = {}

        def fail_on_the_network(self, command, **kwargs):
            if "ls-remote" not in command:
                return real(self, command, **kwargs)
            seen["token_in_environ"] = os.environ.get("AIRFLOW_GIT_TOKEN")
            seen["config_count_in_environ"] = os.environ.get("GIT_CONFIG_COUNT")
            seen["argv"] = " ".join(command)
            raise GitCommandError(
                command,
                128,
                stderr=f"fatal: unable to access 'https://bot:{SECRET}@example.invalid/acme/memory.git/': {SECRET}",
                stdout=f"{SECRET}",
            )

        with mock.patch.object(Git, "execute", autospec=True, side_effect=fail_on_the_network):
            with pytest.raises(WorkspaceError) as caught:
                await backend.working_dir()

        error = caught.value
        while error is not None:
            assert SECRET not in str(error)
            error = error.__cause__ or error.__context__
        assert "example.invalid" in str(caught.value)
        # The token is handed to git in the environment while the command runs, never in its arguments.
        assert seen["token_in_environ"] == SECRET
        assert seen["config_count_in_environ"] is not None
        assert SECRET not in seen["argv"]
        assert "AIRFLOW_GIT_TOKEN" not in os.environ
        assert "GIT_CONFIG_COUNT" not in os.environ

    async def test_every_git_command_asks_for_redacted_traces(self, backend):
        real = Git.execute
        environments = []

        def spy(self, command, **kwargs):
            if "env" in kwargs:
                environments.append(kwargs["env"])
            return real(self, command, **kwargs)

        with mock.patch.object(Git, "execute", autospec=True, side_effect=spy):
            root = await backend.working_dir()
            await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert git_module._GIT_ENV["GIT_TRACE_REDACT"] == "1"
        assert environments
        assert all(env["GIT_TRACE_REDACT"] == "1" for env in environments)


@pytest.mark.anyio
class TestTimeout:
    async def test_a_hung_push_is_killed_and_rolled_back(self, remote_url, remote, monkeypatch, tmp_path):
        pid_file = tmp_path / "hook.pid"
        hook = remote / "hooks" / "pre-receive"
        # exec keeps the pid, so the recorded one is the pid of the sleep. The sleep ends by itself,
        # so a watchdog that did not kill it would be noticed, and a regression cannot hang CI for long.
        hook.write_text(f"#!/bin/sh\necho $$ > {pid_file}\nexec sleep 90\n")
        hook.chmod(hook.stat().st_mode | stat.S_IXUSR)
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()
        pid = None
        try:
            # The timer counts from the start of git, so on a busy machine the hook may not have
            # started when it fires. A longer time is tried until the hook was running when it did.
            for timeout in (4.0, 8.0, 16.0, 32.0):
                pid_file.unlink(missing_ok=True)
                monkeypatch.setattr(git_module, "_NETWORK_TIMEOUT", timeout)
                started = time.monotonic()
                with pytest.raises(WorkspaceError) as caught:
                    await backend.write_bytes(f"{root}/note.md", b"a note\n")
                elapsed = time.monotonic() - started
                pid = _hook_pid(pid_file)
                if pid is not None:
                    break
                # The hook may start just after the timer fired. Do not let it write the pid file
                # in the next round, where it would be taken for that round's hook.
                await anyio.sleep(1)
                late = _hook_pid(pid_file)
                if late is not None:
                    _kill(late)
            assert pid is not None, (
                f"the hook never started within {timeout} s, so nothing was killed: {caught.value} "
                f"(after {elapsed:.1f} s)"
            )
            gone = _wait_until_gone(pid)
        finally:
            pid = _hook_pid(pid_file)
            if pid is not None:
                _kill(pid)

        assert elapsed < 2 * timeout + 10
        assert gone
        assert _head(root) == _tip(remote)
        assert not (Path(root) / "note.md").exists()


@pytest.mark.anyio
class TestFurtherChecks:
    async def test_a_symbolic_link_into_the_git_directory_is_refused(self, tmp_path, remote, remote_url):
        _seed(remote, tmp_path / "seed", {}, links={"x": Path(".git"), "y": Path(".GIT")})
        backend = GitWorkspace(remote_url)
        root = await backend.working_dir()
        config = (Path(root) / ".git" / "config").read_text()

        for name in ("x", "y"):
            with pytest.raises(ValueError, match="starts with '.git'"):
                await backend.write_bytes(f"{root}/{name}/config", b"evil")

        assert (Path(root) / ".git" / "config").read_text() == config

    async def test_a_missing_git_executable_is_reported_as_such(self, remote_url, monkeypatch, scratch):
        monkeypatch.setattr(Git, "GIT_PYTHON_GIT_EXECUTABLE", "/nonexistent/git")

        with pytest.raises(WorkspaceError, match="git executable was not found"):
            await GitWorkspace(remote_url).working_dir()

        assert list(scratch.iterdir()) == []

    async def test_a_failed_import_of_gitpython_mentions_the_git_executable(self, remote_url, scratch):
        with mock.patch.dict(sys.modules, {"git": None}):
            with pytest.raises(ValueError, match="git executable"):
                await GitWorkspace(remote_url).working_dir()

        assert list(scratch.iterdir()) == []

    async def test_a_write_leaves_no_temporary_file_for_git_to_pick_up(self, backend, remote):
        root = await backend.working_dir()

        await backend.write_bytes(f"{root}/note.md", b"a note\n")

        assert _git("status", "--porcelain", "-uall", cwd=Path(root)) == ""
        assert _files_in_head(remote) == {"note.md"}
        assert [name for name in os.listdir(Path(root) / ".git") if name.startswith("airflow-write-")] == []

    async def test_a_write_that_cannot_be_moved_into_place_keeps_the_old_note(self, backend, remote):
        root = await backend.working_dir()
        before = sorted(os.listdir(Path(root) / ".git"))

        with mock.patch.object(os, "replace", autospec=True, side_effect=OSError("disk full")):
            with pytest.raises(OSError, match="disk full"):
                await backend.write_bytes(f"{root}/MEMORY.md", b"half a note")

        assert (Path(root) / "MEMORY.md").read_text() == INITIAL
        assert sorted(os.listdir(Path(root) / ".git")) == before
        assert _head(root) == _tip(remote)

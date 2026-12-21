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

import ctypes
import errno
import fcntl
import os
import shutil
import subprocess
import textwrap
from unittest import mock

import pytest
from click.testing import CliRunner

from airflow_breeze.commands import setup_commands
from airflow_breeze.utils import compact_worktree
from airflow_breeze.utils.shared_options import set_dry_run


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()


@pytest.fixture
def repo(tmp_path, monkeypatch):
    for key in tuple(os.environ):
        if key.startswith("GIT_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("LC_ALL", "C")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "--template=", "-q")
    (repo / ".git/hooks").mkdir(exist_ok=True)
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.org")
    git(repo, "config", "commit.gpgsign", "false")
    git(repo, "config", "core.hooksPath", str(repo / ".git/hooks"))
    git(repo, "config", "core.autocrlf", "false")
    (repo / "stable").write_text("stable")
    (repo / "script").write_text("echo ok")
    (repo / "script").chmod(0o755)
    (repo / "link").symlink_to("stable")
    (repo / ".gitignore").write_text(".venv\n")
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "Initial")
    (repo / "script").unlink()
    git(repo, "restore", "script")
    monkeypatch.setattr(setup_commands, "AIRFLOW_ROOT_PATH", repo)
    return repo


@pytest.fixture
def nul_worktree_list(repo):
    try:
        git(repo, "worktree", "list", "--porcelain", "-z")
    except subprocess.CalledProcessError as error:
        if error.returncode != 129:
            raise
        pytest.skip("NUL-delimited worktree paths require Git 2.36 or newer")


@pytest.fixture
def clones(monkeypatch, nul_worktree_list):
    calls = {}

    def clone(source, temporary):
        shutil.copyfile(source, temporary)
        calls[source] = temporary.stat().st_ino

    monkeypatch.setattr(compact_worktree, "_clone", clone)
    monkeypatch.setattr(compact_worktree, "_FICLONE", 0)
    return calls


def test_add_worktree(repo, tmp_path, clones):
    target = tmp_path / "new tree"
    head = git(repo, "rev-parse", "HEAD")
    (repo / "stable").write_text("edited")
    (repo / ".venv").mkdir()
    (repo / "untracked").touch()
    result = CliRunner().invoke(setup_commands.add_worktree, [str(target)])
    assert result.exit_code == 0, result.output
    assert "Shared 2 files" in result.output
    assert (target / "script").stat().st_ino == clones[repo / "script"]
    assert (target / "stable").stat().st_ino != clones[repo / "stable"]
    assert git(target, "diff-files", "--name-only") == ""
    assert git(target, "rev-parse", "HEAD") == head
    assert git(target, "branch", "--show-current") == ""
    assert git(target, "status", "--porcelain") == ""
    assert (target / "stable").read_text() == "stable"
    assert (target / "link").is_symlink()
    assert not (target / ".venv").exists()
    assert not (target / "untracked").exists()
    assert os.access(target / "script", os.X_OK)
    (target / "script").write_text("changed")
    assert (repo / "script").read_text() == "echo ok"
    assert (repo / "stable").read_text() == "edited"


def test_selects_closest_revision_with_main_ahead(repo, tmp_path, clones):
    old = tmp_path / "previous"
    target = tmp_path / "target"
    git(repo, "worktree", "add", "--detach", old, "HEAD")
    (repo / "new").write_text("new content")
    (repo / "stable").write_text("update")
    git(repo, "add", "new", "stable")
    git(repo, "commit", "-qm", "Add a new file")
    revision = git(repo, "rev-parse", "HEAD")
    for content in ("one", "two"):
        (repo / "later").write_text(content)
        git(repo, "add", "later")
        git(repo, "commit", "-qm", content)
    orphan = tmp_path / "orphan"
    git(repo, "worktree", "add", "--detach", orphan, "HEAD")
    git(orphan, "switch", "--orphan", "unborn")
    compact_worktree.create_worktree(repo, target, "HEAD~2")
    assert old / "script" in clones
    assert old / "stable" not in clones
    assert (target / "stable").read_text() == "update"
    assert git(target, "rev-parse", "HEAD") == revision
    assert (target / "new").read_text() == "new content"
    assert not (target / "later").exists()


def test_same_blob_with_different_checkout_bytes(repo, tmp_path, clones):
    (repo / "line").write_bytes(b"text\n")
    git(repo, "add", "line")
    git(repo, "commit", "-qm", "Add line")
    (repo / ".gitattributes").write_text("line text eol=crlf\n")
    git(repo, "add", ".gitattributes")
    git(repo, "commit", "-qm", "Change line endings")
    (repo / "line").unlink()
    git(repo, "restore", "line")
    assert (repo / "line").read_bytes() == b"text\r\n"
    target = tmp_path / "target"
    compact_worktree.create_worktree(repo, target, "HEAD~1")
    assert (target / "line").read_bytes() == b"text\n"
    assert git(target, "status", "--porcelain") == ""


@pytest.mark.parametrize(("hooks_path", "overridden"), [(None, False), (".git/hooks", True)])
def test_post_checkout_hook_runs_once_after_sharing(repo, tmp_path, clones, hooks_path, overridden):
    git(repo, "config", "--unset", "core.hooksPath")
    if hooks_path:
        git(repo, "config", "core.hooksPath", hooks_path)
    hook = repo / ".git/hooks/post-checkout"
    hook.write_text(
        textwrap.dedent(
            r"""
            #!/bin/sh
            printf "%s\n" "$#" "$@" >> hook.log
            echo "${GIT_CONFIG_PARAMETERS-}" > config.log
            echo hooked > stable
            """
        ).lstrip()
    )
    hook.chmod(0o755)
    head = git(repo, "rev-parse", "HEAD")
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, "HEAD") == (3, "")
    assert (target / "hook.log").read_text().splitlines() == ["3", "0" * len(head), head, "1"]
    assert ("core.hooksPath" in (target / "config.log").read_text()) is overridden
    assert (target / "stable").read_text() == "hooked\n"
    assert (repo / "stable").read_text() == "stable"


@pytest.mark.parametrize("hook_in_source", [True, False])
def test_relative_hooks_path_resolves_from_source_checkout(repo, tmp_path, clones, hook_in_source):
    git(repo, "config", "core.hooksPath", ".githooks")
    hook = repo / ".githooks/post-checkout"
    hook.parent.mkdir()
    hook.write_text("#!/bin/sh\necho ran > hook.log\n")
    hook.chmod(0o755)
    git(repo, "add", "--chmod=+x", ".githooks/post-checkout")
    git(repo, "commit", "-qm", "Add a versioned hook")
    revision = "HEAD~1"
    if not hook_in_source:
        revision = git(repo, "rev-parse", "HEAD")
        git(repo, "switch", "--detach", "HEAD~1")
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, revision) == (3, "")
    assert (target / "hook.log").exists() is hook_in_source


def test_hooks_path_through_git_file_runs_no_hook(repo, tmp_path, clones):
    git(repo, "config", "core.hooksPath", ".git/hooks")
    hook = repo / ".git/hooks/post-checkout"
    hook.write_text("#!/bin/sh\necho ran > hook.log\n")
    hook.chmod(0o755)
    linked = tmp_path / "linked"
    git(repo, "worktree", "add", "--detach", str(linked))
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(linked, target, "HEAD") == (3, "")
    assert not (target / "hook.log").exists()


def report_git_version(monkeypatch, version):
    run = compact_worktree._run_git
    monkeypatch.setattr(
        compact_worktree,
        "_run_git",
        lambda root, *args: version if args == ("version",) else run(root, *args),
    )


def test_oldest_supported_git_shares_files(repo, tmp_path, clones, monkeypatch):
    report_git_version(monkeypatch, b"git version 2.36.0\n")
    assert compact_worktree.create_worktree(repo, tmp_path / "target", "HEAD") == (3, "")


@pytest.mark.parametrize(
    ("git_version", "ficlone", "reason"),
    [
        (b"git version 2.35.8\n", 0, "Sharing files requires Git 2.36 or newer."),
        (b"git version 2.36.0\n", None, "This platform or Python version does not support file cloning."),
    ],
)
def test_git_runs_hook_when_sharing_is_unsupported(repo, tmp_path, monkeypatch, git_version, ficlone, reason):
    hook = repo / ".git/hooks/post-checkout"
    hook.write_text("#!/bin/sh\necho ran >> hook.log\n")
    hook.chmod(0o755)
    monkeypatch.setattr(compact_worktree, "_MACOS", False)
    monkeypatch.setattr(compact_worktree, "_FICLONE", ficlone)
    report_git_version(monkeypatch, git_version)
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, "HEAD") == (0, reason)
    assert (target / "hook.log").read_text() == "ran\n"
    assert (target / "stable").read_text() == "stable"


@pytest.mark.parametrize("step", [["worktree", "add"], ["reset", "--hard"]])
@pytest.mark.parametrize(
    ("error", "expected", "message"),
    [
        (
            subprocess.CalledProcessError(1, "git"),
            compact_worktree.WorktreeError,
            "Git failed to create a worktree",
        ),
        (KeyboardInterrupt(), KeyboardInterrupt, None),
    ],
)
def test_failed_checkout_removes_worktree(
    repo, tmp_path, clones, monkeypatch, step, error, expected, message
):
    run = compact_worktree.run_command

    def fail(command, **kwargs):
        if command[1:3] == step:
            raise error
        return run(command, **kwargs)

    monkeypatch.setattr(compact_worktree, "run_command", fail)
    set_dry_run(True)
    target = tmp_path / "target"
    with pytest.raises(expected, match=message):
        compact_worktree.create_worktree(repo, target, "HEAD")
    assert not target.exists()
    assert git(repo, "worktree", "list", "--porcelain").count("worktree ") == 1
    assert not clones


@pytest.mark.parametrize(
    ("git_version", "result"),
    [
        (b"git version 2.36.0\n", (3, "")),
        (b"git version 2.35.8\n", (0, "Sharing files requires Git 2.36 or newer.")),
    ],
)
def test_global_dry_run_does_not_affect_creation(repo, tmp_path, clones, monkeypatch, git_version, result):
    report_git_version(monkeypatch, git_version)
    set_dry_run(True)
    hook = repo / ".git/hooks/post-checkout"
    hook.write_text("#!/bin/sh\necho ran > hook.log\n")
    hook.chmod(0o755)
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, "HEAD") == result
    assert (target / "hook.log").exists()


def test_interrupt_after_checkout_keeps_worktree(repo, tmp_path, clones, monkeypatch):
    run = compact_worktree.run_command

    def interrupt(command, **kwargs):
        if command[-2:] == ["--git-path", "hooks"]:
            raise KeyboardInterrupt
        return run(command, **kwargs)

    monkeypatch.setattr(compact_worktree, "run_command", interrupt)
    target = tmp_path / "target"
    with pytest.raises(KeyboardInterrupt):
        compact_worktree.create_worktree(repo, target, "HEAD")
    assert (target / ".git").is_file()
    assert (target / "stable").read_text() == "stable"


@pytest.mark.skipif(
    not compact_worktree._MACOS or compact_worktree._O_NOFOLLOW_ANY is None,
    reason="Requires macOS O_NOFOLLOW_ANY",
)
@pytest.mark.parametrize("redirect", ["source", "destination"])
def test_macos_clone_rejects_symlinked_parent(tmp_path, redirect):
    source = tmp_path / "source"
    destination = tmp_path / "destination"
    source.mkdir()
    destination.mkdir()
    (source / "file").write_bytes(b"data")
    outside = tmp_path / "outside"
    (tmp_path / redirect).rename(outside)
    (tmp_path / redirect).symlink_to(outside, target_is_directory=True)
    with pytest.raises(OSError, check=lambda error: error.errno == errno.ELOOP):
        compact_worktree._clone(source / "file", destination / "copy")
    assert not (destination / "copy").exists()


def test_macos_cross_device_clone_is_reported_as_incompatible(tmp_path, monkeypatch):
    def fail(*args):
        ctypes.set_errno(errno.EXDEV)
        return -1

    libc = mock.Mock(spec_set=["fclonefileat"])
    libc.fclonefileat.side_effect = fail
    monkeypatch.setattr(compact_worktree, "_MACOS", True)
    monkeypatch.setattr(compact_worktree, "_O_NOFOLLOW_ANY", 0)
    monkeypatch.setattr(compact_worktree, "_get_libc", lambda: libc)
    (tmp_path / "source").write_bytes(b"data")
    with pytest.raises(
        compact_worktree._IncompatibleReflink, check=lambda error: error.__cause__.errno == errno.EXDEV
    ):
        compact_worktree._clone(tmp_path / "source", tmp_path / "copy")


def test_macos_clone_without_nofollow_any_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(compact_worktree, "_MACOS", True)
    monkeypatch.setattr(compact_worktree, "_O_NOFOLLOW_ANY", None)
    with pytest.raises(OSError, check=lambda error: error.errno == errno.ENOTSUP):
        compact_worktree._clone(tmp_path / "source", tmp_path / "copy")


@pytest.mark.parametrize("code", [errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOTTY, errno.ENOSYS])
def test_clone_failure_retains_checkout(repo, tmp_path, clones, monkeypatch, code):
    def unsupported(source, temporary):
        temporary.write_text("incomplete")
        raise OSError(code, "unsupported")

    monkeypatch.setattr(compact_worktree, "_clone", unsupported)
    target = tmp_path / "target"
    result = CliRunner().invoke(setup_commands.add_worktree, [str(target)])
    assert result.exit_code == 0
    assert "Shared 0 files" in result.output
    assert "Breeze could not share files here. You can use the worktree as usual." in result.output
    assert git(target, "status", "--porcelain") == ""
    assert (target / "stable").read_text() == "stable"


@pytest.mark.parametrize("flags", [[], ["--dry-run"]])
def test_existing_target_is_untouched(repo, tmp_path, flags):
    target = tmp_path / "target"
    target.mkdir()
    result = CliRunner().invoke(setup_commands.add_worktree, [str(target), *flags])
    assert isinstance(result.exception, SystemExit)
    assert result.exit_code == 1
    assert "Destination already exists" in result.output
    assert not list(target.iterdir())


@pytest.mark.parametrize("flags", [[], ["--dry-run"]])
@pytest.mark.parametrize(
    ("revision", "detail"), [("missing-revision", "fatal:"), ("^HEAD", "a single object")]
)
def test_invalid_revision(repo, tmp_path, flags, revision, detail):
    target = tmp_path / "target"
    result = CliRunner().invoke(setup_commands.add_worktree, [str(target), revision, *flags])
    assert isinstance(result.exception, SystemExit)
    assert result.exit_code == 1
    assert f"Cannot resolve {revision}" in result.output
    assert detail in result.output
    assert not target.exists()


def test_native_clone_preserves_independent_writes(repo, tmp_path, nul_worktree_list):
    target = tmp_path / "target"
    try:
        compact_worktree._clone(repo / "stable", tmp_path / "probe")
    except compact_worktree._IncompatibleReflink as error:
        pytest.skip(f"File cloning unavailable for this pair: {error.__cause__}")
    except OSError as error:
        if error.errno not in compact_worktree._CLONE_UNAVAILABLE:
            raise
        pytest.skip(f"File cloning unavailable: {error}")
    assert compact_worktree.create_worktree(repo, target, "HEAD") == (3, "")
    (target / "stable").write_text("change")
    assert (repo / "stable").read_text() == "stable"
    assert git(target, "diff", "--name-only") == "stable"


@pytest.mark.parametrize(
    "name",
    [
        "GIT_CONFIG",
        "GIT_INDEX_FILE",
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_PREFIX",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    ],
)
def test_refuses_git_path_overrides(repo, tmp_path, monkeypatch, name):
    monkeypatch.setenv(name, str(tmp_path / "other-index"))
    target = tmp_path / "target"
    with pytest.raises(ValueError, match=name):
        compact_worktree.create_worktree(repo, target, "HEAD")
    assert not target.exists()


def test_changed_destination_is_preserved(repo, tmp_path, clones, monkeypatch):
    target = tmp_path / "target"

    def edit(path, **kwargs):
        os.utime(path, **kwargs)
        if path.read_bytes() == b"stable":
            (target / "stable").write_text("my edit")

    monkeypatch.setattr(compact_worktree, "utime", edit)
    assert compact_worktree.create_worktree(repo, target, "HEAD") == (2, "")
    assert (target / "stable").read_text() == "my edit"


def test_message_search_revision(repo, tmp_path, clones):
    initial = git(repo, "rev-parse", "HEAD")
    git(repo, "commit", "--allow-empty", "-qm", "Second")
    target = tmp_path / "target"
    compact_worktree.create_worktree(repo, target, ":/^Initial")
    assert git(target, "rev-parse", "HEAD") == initial


def test_failed_hook_reports_retained_worktree(repo, tmp_path, clones):
    hook = repo / ".git/hooks/post-checkout"
    hook.write_text("#!/bin/sh\nexit 5\n")
    hook.chmod(0o755)
    target = tmp_path / "target"
    result = CliRunner().invoke(setup_commands.add_worktree, [str(target)])
    assert result.exit_code != 0
    assert "The post-checkout hook failed and left a worktree at" in result.output
    assert git(target, "rev-parse", "HEAD") == git(repo, "rev-parse", "HEAD")
    assert repo / "stable" in clones


@pytest.mark.parametrize(("same_label", "expected"), [(True, 3), (False, 0)])
def test_linux_security_label_is_preserved(repo, tmp_path, clones, monkeypatch, same_label, expected):
    def get_label(path, name, *, follow_symlinks):
        return b"user" if same_label or not path.name.startswith(".breeze-") else b"admin"

    monkeypatch.setattr(compact_worktree, "_MACOS", False)
    monkeypatch.setattr(compact_worktree, "_LISTXATTR", lambda path, **kwargs: ["security.selinux"])
    monkeypatch.setattr(compact_worktree, "_GETXATTR", get_label)
    target = tmp_path / "target"
    count, _ = compact_worktree.create_worktree(repo, target, "HEAD")
    assert count == expected
    assert git(target, "status", "--porcelain") == ""


def test_missing_donor_file_does_not_stop_sharing(repo, tmp_path, clones):
    (repo / "stable").unlink()
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, "HEAD") == (2, "")
    assert (target / "stable").read_text() == "stable"
    assert not (repo / "stable").exists()


def test_failed_add_cleans_new_directory(repo, tmp_path):
    target = tmp_path / "gone"
    git(repo, "worktree", "add", "--detach", target, "HEAD")
    git(repo, "worktree", "lock", target)
    shutil.rmtree(target)
    result = CliRunner().invoke(setup_commands.add_worktree, [str(target)])
    assert result.exit_code == 1
    assert "Git failed to create a worktree" in result.output
    assert not target.exists()


def test_private_staging_in_checkout(repo, tmp_path, clones, monkeypatch):
    target = tmp_path / "target"
    source = repo / "nested"
    source.mkdir()
    (source / "tracked").write_text("data")
    git(repo, "add", "nested")
    git(repo, "commit", "-qm", "Add nested file")

    def clone(path, temporary):
        assert temporary.parent.parent == target
        assert temporary.parent.stat().st_mode & 0o077 == 0
        shutil.copyfile(path, temporary)

    monkeypatch.setattr(compact_worktree, "_clone", clone)
    assert compact_worktree.create_worktree(repo, target, "HEAD") == (4, "")
    assert git(target, "status", "--porcelain") == ""


@pytest.mark.parametrize(("parent", "error"), [("missing", FileNotFoundError), ("file", NotADirectoryError)])
def test_invalid_parent(repo, tmp_path, parent, error):
    (tmp_path / "file").touch()
    with pytest.raises(error, match=parent):
        compact_worktree.create_worktree(repo, tmp_path / parent / "branch", "HEAD", dry_run=True)


def test_no_overlap(repo, tmp_path, clones):
    git(repo, "rm", "-q", "-r", ".")
    git(repo, "commit", "-qm", "Empty")
    target = tmp_path / "target"
    count, message = compact_worktree.create_worktree(repo, target, "HEAD~1")
    assert count == 0
    assert "No matching worktree" in message
    assert (target / "stable").read_text() == "stable"


def test_ineligible_donor(repo, tmp_path, clones):
    for name in ("stable", "script", ".gitignore"):
        (repo / name).unlink()
    target = tmp_path / "target"
    count, message = compact_worktree.create_worktree(repo, target, "HEAD")
    assert count == 0
    assert "No eligible files" in message
    assert git(target, "status", "--porcelain") == ""


@pytest.mark.parametrize(
    ("code", "refresh_fails"),
    [(errno.ENOSPC, False), (errno.ENOTSUP, False), (errno.EINVAL, False), (errno.ENOSPC, True)],
)
def test_partial_failure_keeps_completed_clones(repo, tmp_path, clones, monkeypatch, code, refresh_fails):
    clone = compact_worktree._clone
    run = compact_worktree._run_git

    def fail_after_one(source, temporary):
        if clones:
            raise OSError(code, os.strerror(code))
        clone(source, temporary)

    def fail_refresh(root, *args):
        if refresh_fails and args[0] == "update-index":
            raise subprocess.CalledProcessError(1, ["git", *args])
        return run(root, *args)

    monkeypatch.setattr(compact_worktree, "_clone", fail_after_one)
    monkeypatch.setattr(compact_worktree, "_run_git", fail_refresh)
    target = tmp_path / "target"
    count, message = compact_worktree.create_worktree(repo, target, "HEAD")
    assert count == 1
    assert "Stopped sharing files" in message
    assert os.strerror(code) in message
    assert ("update-index" in message) is refresh_fails
    assert git(target, "status", "--porcelain") == ""


def test_interrupted_clone_does_not_leave_local_edits(repo, tmp_path, clones, monkeypatch):
    target = tmp_path / "target"
    (repo / "stable").write_text("edited")

    def interrupt(source, temporary):
        shutil.copyfile(source, temporary)
        if source.name == "stable":
            assert temporary.read_text() == "edited"
            assert temporary.parent.stat().st_mode & 0o077 == 0
            git(target, "add", "-A")
            assert git(target, "diff", "--cached", "--name-only") == ""
            assert git(target, "status", "--porcelain") == ""
            raise KeyboardInterrupt("interrupted during clone")

    monkeypatch.setattr(compact_worktree, "_clone", interrupt)
    with pytest.raises(KeyboardInterrupt, match="interrupted during clone"):
        compact_worktree.create_worktree(repo, target, "HEAD")
    assert (target / "stable").read_text() == "stable"
    assert not list(target.glob(".breeze-*"))
    assert git(target, "status", "--porcelain") == ""


@pytest.mark.parametrize("flags", [[], ["--dry-run"]])
def test_revision_warning_reaches_user(repo, tmp_path, flags):
    target = tmp_path / "target"
    git(repo, "tag", "both")
    git(repo, "branch", "both")
    git(repo, "config", "core.warnAmbiguousRefs", "true")
    result = CliRunner().invoke(setup_commands.add_worktree, [str(target), "both", *flags])
    assert result.exit_code == 0, result.output
    assert "ambiguous" in result.output


@pytest.mark.parametrize("stale_state", ["empty", "other-repository", "locked-inside-source"])
def test_stale_registration_is_not_used_as_a_source(repo, tmp_path, clones, stale_state):
    stale = repo / "lost" if stale_state == "locked-inside-source" else tmp_path / "a"
    valid = tmp_path / "valid"
    for path in (stale, valid):
        git(repo, "worktree", "add", "--detach", path, "HEAD")
    if stale_state == "locked-inside-source":
        git(repo, "worktree", "lock", stale)
    git(repo, "commit", "--allow-empty", "-qm", "Next")
    shutil.rmtree(stale)
    stale.mkdir()
    if stale_state == "other-repository":
        git(stale, "init", "-q", "--template=")
        (stale / "stable").write_text("stable")
        git(stale, "add", "stable")
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, "HEAD~1") == (3, "")
    assert valid / "stable" in clones
    assert not any(source.is_relative_to(stale) for source in clones)


def test_source_registered_through_symlink_is_resolved(repo, tmp_path, clones):
    old = tmp_path / "old"
    old.mkdir()
    git(repo, "worktree", "add", "--detach", old / "source", "HEAD")
    git(repo, "commit", "--allow-empty", "-qm", "Next")
    new = tmp_path / "new"
    old.rename(new)
    old.symlink_to(new, target_is_directory=True)
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, "HEAD~1") == (3, "")
    assert new / "source/stable" in clones


@pytest.mark.skipif(not compact_worktree._MACOS, reason="macOS extended permissions")
def test_inherited_acl_disables_sharing(repo, tmp_path, clones):
    parent = tmp_path / "parent"
    parent.mkdir()
    subprocess.run(["chmod", "+a", "everyone allow list,search,directory_inherit", parent], check=True)
    count, reason = compact_worktree.create_worktree(repo, parent / "target", "HEAD")
    assert count == 0
    assert "extended permissions" in reason
    assert not clones


def test_failed_worktree_list_keeps_checkout(repo, tmp_path, monkeypatch, nul_worktree_list):
    monkeypatch.setattr(compact_worktree, "_FICLONE", 0)
    run = compact_worktree._run_git

    def fail_list(root, *args):
        if args == ("worktree", "list", "--porcelain", "-z"):
            raise subprocess.CalledProcessError(129, ["git", *args])
        return run(root, *args)

    monkeypatch.setattr(compact_worktree, "_run_git", fail_list)
    target = tmp_path / "target"
    _, preview = compact_worktree.create_worktree(repo, target, "HEAD", dry_run=True)
    assert "Would create" in preview
    assert "Could not check existing registrations" in preview
    _, preview = compact_worktree.create_worktree(repo, tmp_path / "a\nb", "HEAD", dry_run=True)
    assert "Could not check existing registrations" in preview
    count, message = compact_worktree.create_worktree(repo, target, "HEAD")
    assert count == 0
    assert "Could not finish sharing files" in message
    assert (target / "stable").read_text() == "stable"
    assert git(target, "status", "--porcelain") == ""


@pytest.mark.parametrize("code", [errno.EACCES, errno.ENOTDIR, errno.ELOOP])
def test_unreadable_source_does_not_stop_sharing(repo, tmp_path, clones, monkeypatch, code):
    clone = compact_worktree._clone

    def unreadable(source, temporary):
        if source.name == "script":
            raise OSError(code, os.strerror(code))
        clone(source, temporary)

    monkeypatch.setattr(compact_worktree, "_clone", unreadable)
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, "HEAD") == (2, "")
    assert (target / "script").read_text() == "echo ok"
    assert repo / "stable" in clones


def test_dirty_checkout_is_untouched(repo, tmp_path, clones):
    target = tmp_path / "target"
    git(repo, "worktree", "add", "--detach", target, "HEAD")
    (target / "stable").write_text("edited")
    assert compact_worktree._share_checkout(repo, git(repo, "rev-parse", "HEAD"), target) == (
        0,
        "The checkout has local changes.",
    )
    assert not clones
    assert (target / "stable").read_text() == "edited"


def test_ineligible_files_are_not_cloned(repo, tmp_path, clones):
    (repo / "script").chmod(0o644)
    (repo / "stable").write_text("longer edit")
    target = tmp_path / "target"
    result = CliRunner().invoke(setup_commands.add_worktree, [str(target)])
    assert result.exit_code == 0
    assert "Shared 1 file using" in result.output
    assert list(clones) == [repo / ".gitignore"]
    assert git(target, "status", "--porcelain") == ""


@pytest.mark.parametrize("revision", ["HEAD~1", "HEAD~2"])
def test_worktree_without_checkout_does_not_hide_source(repo, tmp_path, clones, revision):
    empty = tmp_path / "a"
    valid = tmp_path / "b"
    git(repo, "commit", "--allow-empty", "-qm", "Source")
    git(repo, "worktree", "add", "--detach", "--no-checkout", empty, "HEAD")
    git(repo, "worktree", "add", "--detach", valid, "HEAD")
    git(repo, "commit", "--allow-empty", "-qm", "Next")
    (empty / "untracked").write_text("unrelated")
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, revision) == (3, "")
    assert valid / "stable" in clones
    assert not (target / "untracked").exists()


def test_dry_run_peels_annotated_tag(repo, tmp_path):
    git(repo, "tag", "-a", "demo", "-m", "Demo")
    target = tmp_path / "target"
    _, message = compact_worktree.create_worktree(repo, target, "demo", dry_run=True)
    assert git(repo, "rev-parse", "HEAD") in message
    assert not target.exists()


@pytest.mark.parametrize("revision", ["HEAD:stable", "--all"])
def test_non_commit_revision(repo, tmp_path, revision):
    target = tmp_path / "target"
    with pytest.raises(compact_worktree.WorktreeError, match="Cannot resolve"):
        compact_worktree.create_worktree(repo, target, revision)
    assert not target.exists()


def test_checkout_timestamp_is_preserved(repo, tmp_path, clones, monkeypatch):
    target = tmp_path / "target"
    old = 1000000000
    os.utime(repo / "stable", (old, old))
    times = {}

    def copy_with_time(source, temporary):
        times[source.name] = (target / source.name).stat().st_mtime_ns
        shutil.copy2(source, temporary)

    monkeypatch.setattr(compact_worktree, "_clone", copy_with_time)
    assert compact_worktree.create_worktree(repo, target, "HEAD") == (3, "")
    assert (target / "stable").stat().st_mtime_ns == times["stable"]
    assert (repo / "stable").stat().st_mtime == old


def test_truncated_clone_never_replaces_checkout(repo, tmp_path, clones, monkeypatch):
    def truncate(source, temporary):
        temporary.write_bytes(source.read_bytes()[:-1])

    monkeypatch.setattr(compact_worktree, "_clone", truncate)
    target = tmp_path / "target"
    count, _ = compact_worktree.create_worktree(repo, target, "HEAD")
    assert count == 0
    assert (target / "stable").read_text() == "stable"
    assert git(target, "status", "--porcelain") == ""


@pytest.mark.parametrize("flags", [[], ["--dry-run"]])
def test_symlink_loop_in_parent_is_a_cli_error(repo, tmp_path, flags):
    loop = tmp_path / "loop"
    loop.symlink_to(loop, target_is_directory=True)
    result = CliRunner().invoke(setup_commands.add_worktree, [str(loop / "target"), *flags])
    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert "loop" in result.output


@pytest.mark.parametrize("code", [errno.EINVAL, errno.EXDEV])
@pytest.mark.parametrize(
    ("reject_all", "expected"),
    [
        (False, (2, "")),
        (True, (0, "Breeze could not share files here. You can use the worktree as usual.")),
    ],
)
def test_linux_skips_incompatible_reflink_pair(
    repo, tmp_path, monkeypatch, nul_worktree_list, code, reject_all, expected
):
    def clone(destination, request, source):
        data = os.read(source, 1024)
        if reject_all or data == b"echo ok":
            raise OSError(code, "Incompatible file pair")
        destination.write(data)

    monkeypatch.setattr(compact_worktree, "_MACOS", False)
    monkeypatch.setattr(compact_worktree, "_FICLONE", 0)
    monkeypatch.setattr(compact_worktree, "_read_attributes", lambda path: b"")
    fake_fcntl = mock.create_autospec(fcntl)
    fake_fcntl.ioctl.side_effect = clone
    monkeypatch.setattr(compact_worktree, "fcntl", fake_fcntl)
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, "HEAD") == expected
    assert (target / "script").read_bytes() == b"echo ok"
    assert git(target, "status", "--porcelain") == ""


def test_linux_does_not_clone_through_a_directory_symlink(repo, tmp_path, monkeypatch, nul_worktree_list):
    nested = repo / "nested"
    nested.mkdir()
    (nested / "file").write_text("public")
    git(repo, "add", "nested")
    git(repo, "commit", "-qm", "Add nested file")
    outside = tmp_path / "outside"
    nested.rename(outside)
    (outside / "file").write_text("secret")
    nested.symlink_to(outside, target_is_directory=True)
    seen = []

    def clone(destination, request, source):
        data = os.read(source, 1024)
        seen.append(data)
        destination.write(data)

    monkeypatch.setattr(compact_worktree, "_MACOS", False)
    monkeypatch.setattr(compact_worktree, "_FICLONE", 0)
    monkeypatch.setattr(compact_worktree, "_read_attributes", lambda path: b"")
    fake_fcntl = mock.create_autospec(fcntl)
    fake_fcntl.ioctl.side_effect = clone
    monkeypatch.setattr(compact_worktree, "fcntl", fake_fcntl)
    target = tmp_path / "target"
    assert compact_worktree.create_worktree(repo, target, "HEAD") == (3, "")
    assert b"secret" not in seen
    assert b"stable" in seen
    assert (target / "nested/file").read_text() == "public"
    assert (outside / "file").read_text() == "secret"


@pytest.mark.skipif(not hasattr(os, "O_PATH") or os.getuid() == 0, reason="Requires unprivileged Linux")
def test_linux_source_through_search_only_directory(tmp_path):
    directory = tmp_path / "private"
    directory.mkdir()
    source = directory / "tracked"
    source.write_bytes(b"ok")
    directory.chmod(0o111)
    try:
        with os.fdopen(compact_worktree._open_linux_source(source), "rb") as stream:
            assert stream.read() == b"ok"
    finally:
        directory.chmod(0o700)


@pytest.mark.parametrize("dry_run", [True, False])
def test_invalid_destination_name(repo, tmp_path, dry_run):
    name_limit = os.pathconf(tmp_path, "PC_NAME_MAX")
    if name_limit == -1:
        pytest.skip("No filename limit on this filesystem")
    target = tmp_path / ("x" * (name_limit + 1))
    with pytest.raises(OSError, match=os.strerror(errno.ENAMETOOLONG)) as error:
        compact_worktree.create_worktree(repo, target, "HEAD", dry_run=dry_run)
    assert error.value.errno == errno.ENAMETOOLONG


@pytest.mark.parametrize("options", [[], ["--lock"]])
@pytest.mark.parametrize("name", ["missing tree", "Missing Tree"])
def test_dry_run_rejects_missing_registered_destination(repo, tmp_path, options, name, nul_worktree_list):
    git(repo, "config", "core.ignoreCase", "true")
    target = tmp_path / "missing tree"
    git(repo, "worktree", "add", "--detach", *options, target, "HEAD")
    shutil.rmtree(target)
    before = git(repo, "worktree", "list", "--porcelain")
    result = CliRunner().invoke(setup_commands.add_worktree, [str(tmp_path / name), "--dry-run"])
    assert result.exit_code == 1
    assert "already registered" in result.output
    assert not target.exists()
    assert git(repo, "worktree", "list", "--porcelain") == before


@pytest.mark.skipif(os.getuid() == 0, reason="Root can write to read-only directories")
def test_dry_run_rejects_unwritable_parent(repo, tmp_path):
    parent = tmp_path / "readonly"
    parent.mkdir(mode=0o555)
    try:
        with pytest.raises(PermissionError, match="readonly"):
            compact_worktree.create_worktree(repo, parent / "target", "HEAD", dry_run=True)
    finally:
        parent.chmod(0o700)


def test_dry_run_resolves_registered_parent(repo, tmp_path, nul_worktree_list):
    old = tmp_path / "old"
    old.mkdir()
    git(repo, "worktree", "add", "--detach", "--lock", old / "review", "HEAD")
    shutil.rmtree(old)
    new = tmp_path / "new"
    new.mkdir()
    old.symlink_to(new, target_is_directory=True)
    with pytest.raises(compact_worktree.WorktreeError, match="already registered"):
        compact_worktree.create_worktree(repo, new / "review", "HEAD", dry_run=True)


def test_explicit_root_dry_run_overrides_environment(repo, tmp_path, monkeypatch):
    monkeypatch.setenv("DRY_RUN", "false")
    monkeypatch.setitem(setup_commands.main.commands, "setup", setup_commands.setup_group)
    monkeypatch.setattr(
        "airflow_breeze.commands.main_command.generate_provider_dependencies_if_needed", lambda: None
    )
    target = tmp_path / "preview"
    before = git(repo, "worktree", "list", "--porcelain")
    result = CliRunner().invoke(setup_commands.main, ["--dry-run", "setup", "add-worktree", str(target)])
    assert result.exit_code == 0, result.output
    assert "Would create" in result.output
    assert not target.exists()
    assert git(repo, "worktree", "list", "--porcelain") == before

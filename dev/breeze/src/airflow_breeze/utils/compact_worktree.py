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
"""Share unchanged files in a new Git worktree without linking writable inodes."""

from __future__ import annotations

import ctypes
import errno
import fcntl
import os
import re
import stat
import subprocess
import sys
from functools import cache
from os import utime
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow_breeze.utils.run_utils import run_command

_MACOS = sys.platform == "darwin"
_O_NOFOLLOW_ANY = getattr(os, "O_NOFOLLOW_ANY", None)
_CLONE_NOOWNERCOPY = 0x0002
_XATTR_NOFOLLOW = 1
_ACL_TYPE_EXTENDED = 0x100
# FICLONE requires Python 3.12 on Linux. Darwin uses libc for extended attributes.
_FICLONE = getattr(fcntl, "FICLONE", None)
_LISTXATTR = getattr(os, "listxattr", None)
_GETXATTR = getattr(os, "getxattr", None)
_CLONE_UNAVAILABLE = {errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOTTY, errno.ENOSYS}
_GIT_OVERRIDES = (
    "GIT_CONFIG",
    "GIT_INDEX_FILE",
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_PREFIX",
    "GIT_COMMON_DIR",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
)


@cache
def _get_libc() -> ctypes.CDLL:
    libc = ctypes.CDLL(None, use_errno=True)
    if _MACOS:
        libc.acl_get_file.argtypes = (ctypes.c_char_p, ctypes.c_int)
        libc.acl_get_file.restype = ctypes.c_void_p
        libc.acl_free.argtypes = (ctypes.c_void_p,)
        libc.fclonefileat.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32)
        libc.listxattr.argtypes = (ctypes.c_char_p, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int)
        libc.listxattr.restype = ctypes.c_ssize_t
        libc.getxattr.argtypes = (
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_uint32,
            ctypes.c_int,
        )
        libc.getxattr.restype = ctypes.c_ssize_t
    return libc


def _run_git(root: Path, *args: str) -> bytes:
    result = run_command(["git", *args], cwd=root, capture_output=True, dry_run_override=False)
    if result.stderr:
        sys.stderr.write(os.fsdecode(result.stderr))
    return result.stdout


def _list_regular_files(root: Path, commit: str) -> dict[bytes, bytes]:
    files = {}
    for record in _run_git(root, "ls-tree", "-rz", commit).split(b"\0")[:-1]:
        metadata, name = record.split(b"\t", 1)
        mode = metadata.partition(b" ")[0]
        if mode in (b"100644", b"100755"):
            files[name] = metadata
    return files


def _has_index(source: Path, common_dir: bytes) -> bool:
    # A worktree created with --no-checkout already has a HEAD, but no index.
    try:
        # A locked but missing worktree can resolve to its parent repository instead.
        top = _run_git(source, "rev-parse", "--show-toplevel").removesuffix(b"\n")
        if not source.samefile(os.fsdecode(top)):
            return False
        # A stale registration can point to a directory reused by another repository.
        if _run_git(source, "rev-parse", "--path-format=absolute", "--git-common-dir") != common_dir:
            return False
        index = _run_git(source, "rev-parse", "--git-path", "index").removesuffix(b"\n")
        return (source / os.fsdecode(index)).is_file()
    except (OSError, subprocess.CalledProcessError):
        return False


def _select_source(root: Path, commit: str, target: Path) -> tuple[Path | None, set[bytes]]:
    candidates: dict[str, list[Path]] = {}
    common_dir = _run_git(root, "rev-parse", "--path-format=absolute", "--git-common-dir")
    device = target.stat().st_dev
    for record in _run_git(root, "worktree", "list", "--porcelain", "-z").split(b"\0\0"):
        fields = dict(field.split(b" ", 1) for field in record.split(b"\0") if b" " in field)
        if b"HEAD" not in fields or b"prunable" in fields:
            continue
        source = Path(os.fsdecode(fields[b"worktree"]))
        try:
            if not source.is_dir() or source.samefile(target) or source.stat().st_dev != device:
                continue
            # Clones refuse symbolic links, and a moved worktree can stay registered through one.
            source = source.resolve()
        except OSError:
            continue
        revision = fields[b"HEAD"].decode("ascii")
        if revision == commit:
            if _has_index(source, common_dir):
                return source, set(_list_regular_files(root, commit))
            continue
        if revision.strip("0"):
            candidates.setdefault(revision, []).append(source)

    distances: list[tuple[int, Path, str]] = []
    for revision, sources in candidates.items():
        try:
            distance = int(_run_git(root, "rev-list", "--count", f"{revision}...{commit}"))
        except subprocess.CalledProcessError:
            continue
        distances.extend((distance, source, revision) for source in sources)
    wanted = _list_regular_files(root, commit)
    for _, source, revision in sorted(distances):
        if not _has_index(source, common_dir):
            continue
        try:
            entries = _list_regular_files(root, revision)
        except subprocess.CalledProcessError:
            continue
        if common := {path for path, entry in wanted.items() if entries.get(path) == entry}:
            return source, common
    return None, set()


def _open_linux_source(source: Path) -> int:
    # O_NOFOLLOW only applies to the last component. Walk each directory by descriptor.
    path = source.absolute()
    # Only search permission is needed on the ancestors.
    flags = getattr(os, "O_PATH", os.O_RDONLY) | os.O_DIRECTORY | os.O_NOFOLLOW
    parent = os.open(path.anchor, flags)
    try:
        for part in path.parts[1:-1]:
            child = os.open(part, flags, dir_fd=parent)
            os.close(parent)
            parent = child
        return os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    finally:
        os.close(parent)


class _IncompatibleReflink(Exception):
    """The filesystem cannot share this file pair but may support others."""


def _clone(source: Path, temporary: Path) -> None:
    if _MACOS:
        # Open both paths by descriptor because macOS 14 rejects the no-follow-any flag on clonefile.
        if _O_NOFOLLOW_ANY is None:
            raise OSError(errno.ENOTSUP, "Cannot open clone paths without following symlinks")
        flags = os.O_RDONLY | _O_NOFOLLOW_ANY
        with os.fdopen(os.open(source, flags | os.O_NONBLOCK), "rb") as src:
            directory = os.open(temporary.parent, flags | os.O_DIRECTORY)
            try:
                if _get_libc().fclonefileat(
                    src.fileno(), directory, os.fsencode(temporary.name), _CLONE_NOOWNERCOPY
                ):
                    code = ctypes.get_errno()
                    error = OSError(code, os.strerror(code))
                    # A mount point inside the source checkout only affects the files below it.
                    if code == errno.EXDEV:
                        raise _IncompatibleReflink from error
                    raise error
            finally:
                os.close(directory)
    elif _FICLONE is not None:
        with (
            os.fdopen(_open_linux_source(source), "rb") as src,
            temporary.open("xb") as dst,
        ):
            try:
                fcntl.ioctl(dst, _FICLONE, src.fileno())
            except OSError as error:
                # Btrfs can reject one pair when their copy-on-write settings differ.
                if error.errno in (errno.EINVAL, errno.EXDEV):
                    raise _IncompatibleReflink from error
                raise
    else:
        raise OSError(errno.ENOTSUP, "File cloning is unavailable")


def _read_attributes(path: Path) -> bytes | None:
    """Return a comparable label, empty bytes for no attributes or None to skip this file."""
    if not _MACOS:
        if _LISTXATTR is None or _GETXATTR is None:
            return None
        labels = _LISTXATTR(path, follow_symlinks=False)
        if not labels:
            return b""
        if labels == ["security.selinux"]:
            return _GETXATTR(path, "security.selinux", follow_symlinks=False)
        return None
    names = ctypes.create_string_buffer(128)
    length = _get_libc().listxattr(bytes(path), names, len(names), _XATTR_NOFOLLOW)
    if length == 0:
        return b""
    key = b"com.apple.provenance"
    if length < 0 or names.raw[:length] != key + b"\0":
        return None
    value = ctypes.create_string_buffer(256)
    size = _get_libc().getxattr(bytes(path), key, value, len(value), 0, _XATTR_NOFOLLOW)
    return value.raw[:size] if size > 0 else None


def _has_macos_acl(path: Path) -> bool:
    # An inherited macOS ACL can grant access even with mode 0700.
    libc = _get_libc()
    if acl := libc.acl_get_file(bytes(path), _ACL_TYPE_EXTENDED):
        libc.acl_free(acl)
        return True
    return ctypes.get_errno() != errno.ENOENT


def _share_file(source: Path, target: Path, temporary: Path) -> bool:
    original = target.lstat()
    donor = source.lstat()
    if not stat.S_ISREG(original.st_mode) or original.st_nlink != 1 or not original.st_size:
        return False
    if (
        donor.st_mode != original.st_mode
        or donor.st_size != original.st_size
        or getattr(donor, "st_flags", 0) != 0
    ):
        return False
    if original.st_uid != os.getuid() or original.st_mode & 0o7000 or getattr(original, "st_flags", 0) != 0:
        return False
    if (attrs := _read_attributes(target)) is None:
        return False
    if _MACOS and _has_macos_acl(target):
        return False
    try:
        _clone(source, temporary)
        copy = temporary.lstat()
        if (copy.st_uid, copy.st_gid) != (original.st_uid, original.st_gid) or getattr(
            copy, "st_flags", 0
        ) != 0:
            return False
        if (
            not stat.S_ISREG(copy.st_mode)
            or _read_attributes(temporary) != attrs
            or (_MACOS and _has_macos_acl(temporary))
        ):
            return False
        # Compare the snapshot, not the live source. Filters and line endings can differ even
        # for the same Git blob, and a dirty source can change while the checkout runs.
        with temporary.open("rb") as snapshot, target.open("rb") as checkout:
            while chunk := snapshot.read(128 * 1024):
                if chunk != checkout.read(len(chunk)):
                    return False
            if checkout.read(1):
                return False
        temporary.chmod(stat.S_IMODE(original.st_mode))
        # Keep the checkout timestamp instead of a potentially much older donor timestamp.
        utime(temporary, ns=(original.st_atime_ns, original.st_mtime_ns))
        current = target.lstat()
        if not os.path.samestat(original, current) or current.st_ctime_ns != original.st_ctime_ns:
            return False
        temporary.replace(target)
        return True
    finally:
        temporary.unlink(missing_ok=True)


def _find_reason_not_to_share(root: Path) -> str:
    if not _MACOS and _FICLONE is None:
        return "This platform or Python version does not support file cloning."
    version = re.search(rb"(\d+)\.(\d+)", _run_git(root, "version"))
    if version is None or (int(version[1]), int(version[2])) < (2, 36):
        return "Sharing files requires Git 2.36 or newer."
    return ""


def _get_hooks_directory(checkout: Path) -> str:
    try:
        result = run_command(
            ["git", "rev-parse", "--path-format=absolute", "--git-path", "hooks"],
            cwd=checkout,
            capture_output=True,
            dry_run_override=False,
            no_output_dump_on_exception=True,
        )
    except subprocess.CalledProcessError:
        # A relative core.hooksPath through .git does not resolve in a linked worktree, so Git
        # finds no hooks there.
        return os.devnull
    return os.fsdecode(result.stdout.removesuffix(b"\n"))


def _find_hooks_override(root: Path, target: Path) -> list[str]:
    """Return the Git options that make the new worktree run the hooks Git would run from root."""
    hooks = _get_hooks_directory(root)
    # Hooks inherit the override, so only set it when the new worktree would find other hooks.
    if hooks == _get_hooks_directory(target):
        return []
    # Git resolves a relative core.hooksPath from the checkout that runs the command.
    return ["-c", f"core.hooksPath={hooks}"]


def _remove_empty_directory(path: Path) -> None:
    if path.is_dir() and not any(path.iterdir()):
        path.rmdir()


class WorktreeError(ValueError):
    """A Git checkout or input validation failure."""


def _resolve_commit(root: Path, revision: str) -> str:
    """Return the commit ID for a revision, including annotated tags and message searches."""
    try:
        # Match Git worktree add when a short commit ID also names a tree or blob.
        oid = (
            _run_git(
                root,
                "-c",
                "core.disambiguate=committish",
                "rev-parse",
                "--verify",
                "--end-of-options",
                revision,
            )
            .strip()
            .decode("ascii")
        )
        if not re.fullmatch("[0-9a-f]+", oid):
            raise WorktreeError(f"Cannot resolve {revision} to a single object.")
        return (
            _run_git(root, "rev-parse", "--verify", "--end-of-options", f"{oid}^{{commit}}")
            .strip()
            .decode("ascii")
        )
    except subprocess.CalledProcessError as error:
        raise WorktreeError(
            f"Cannot resolve {revision} to a commit. {os.fsdecode(error.stderr).strip()}"
        ) from error


def _check_destination(root: Path, target: Path) -> str:
    """Check obvious conflicts without reserving the directory during a dry run."""
    if not os.access(target.parent, os.W_OK | os.X_OK):
        raise PermissionError(errno.EACCES, os.strerror(errno.EACCES), str(target.parent))
    try:
        registrations = _run_git(root, "worktree", "list", "--porcelain", "-z")
        ignore_case = _run_git(root, "config", "--bool", "--default", "false", "core.ignoreCase").strip()
    except subprocess.CalledProcessError as error:
        if error.returncode == 129:
            # Git before 2.36 cannot unambiguously list paths containing newlines.
            return " Could not check existing registrations with this version of Git."
        raise WorktreeError(
            f"Cannot check registered worktrees. {os.fsdecode(error.stderr or b'').strip()}"
        ) from error
    destination = bytes(target)
    for field in registrations.split(b"\0"):
        if not field.startswith(b"worktree "):
            continue
        registered = os.path.realpath(field.removeprefix(b"worktree "))
        if registered == destination or (
            ignore_case == b"true" and registered.lower() == destination.lower()
        ):
            raise WorktreeError(f"Destination is already registered as a Git worktree: {target}")
    return ""


def create_worktree(
    root: Path, destination: Path, revision: str, *, dry_run: bool = False
) -> tuple[int, str]:
    """Return the number of cloned files and an optional message for the user."""
    for key in _GIT_OVERRIDES:
        if key in os.environ:
            raise WorktreeError(f"Unset {key} before adding a worktree.")
    commit = _resolve_commit(root, revision)
    try:
        parent = destination.parent.resolve(strict=True)
    except RuntimeError as error:
        # Before Python 3.13, Path.resolve raises RuntimeError for symlink loops.
        raise WorktreeError(str(error)) from error
    if not parent.is_dir():
        raise NotADirectoryError(f"Not a directory: {parent}")
    target = parent / destination.name
    try:
        target.lstat()
    except FileNotFoundError:
        pass
    else:
        raise FileExistsError(f"Destination already exists: {target}")
    if dry_run:
        warning = _check_destination(root, target)
        return 0, f"Would create a detached worktree at {destination} from {commit}.{warning}"
    skip_reason = _find_reason_not_to_share(root)
    add = ["git", "worktree", "add", "--detach"]
    # Reserve the name exclusively. Git itself accepts a pre-existing empty directory.
    target.mkdir()
    try:
        if skip_reason:
            run_command([*add, str(target), commit], cwd=root, dry_run_override=False)
            return 0, skip_reason
        # Check out the way Git does, but run the post-checkout hook after sharing files, because
        # it may change them. --no-checkout skips only that hook, so the other hooks still run.
        run_command([*add, "--no-checkout", str(target), commit], cwd=root, dry_run_override=False)
        try:
            run_command(
                ["git", "reset", "--hard", "--no-recurse-submodules"], cwd=target, dry_run_override=False
            )
        except BaseException:
            # Git removes a worktree that it could not check out, also when interrupted.
            run_command(
                ["git", "worktree", "remove", "--force", str(target)],
                cwd=root,
                check=False,
                dry_run_override=False,
            )
            raise
        hooks_override = _find_hooks_override(root, target)
    except subprocess.CalledProcessError as error:
        if (target / ".git").is_file():
            raise WorktreeError(f"Git returned an error but left a worktree at {target}.") from error
        _remove_empty_directory(target)
        raise WorktreeError(f"Git failed to create a worktree at {target}.") from error
    except BaseException:
        _remove_empty_directory(target)
        raise
    result = _share_checkout(root, commit, target)
    hook = ["hook", "run", "--ignore-missing", "post-checkout", "--", "0" * len(commit), commit, "1"]
    try:
        run_command(["git", *hooks_override, *hook], cwd=target, dry_run_override=False)
    except subprocess.CalledProcessError as error:
        raise WorktreeError(f"The post-checkout hook failed and left a worktree at {target}.") from error
    return result


def _share_checkout(root: Path, commit: str, target: Path) -> tuple[int, str]:
    count = 0
    reason = ""
    incompatible = False
    try:
        if _run_git(target, "status", "--porcelain", "-uno"):
            return 0, "The checkout has local changes."
        source, matches = _select_source(root, commit, target)
        if source is None:
            return 0, "No matching worktree on this filesystem."
        # A dirty source can contain private edits. Keep snapshots inaccessible until verified.
        with TemporaryDirectory(dir=target, prefix=".breeze-") as directory:
            staging = Path(directory)
            if _MACOS and _has_macos_acl(staging):
                return 0, "The temporary directory has extended permissions."
            # SIGKILL bypasses cleanup. Never let git add -A pick up an unverified snapshot.
            (staging / ".gitignore").write_text("*\n", encoding="utf-8")
            temporary = staging / ".breeze-snapshot"
            for name in sorted(matches):
                path = os.fsdecode(name)
                try:
                    count += _share_file(source / path, target / path, temporary)
                except _IncompatibleReflink:
                    incompatible = True
                except (FileNotFoundError, PermissionError, NotADirectoryError):
                    continue
                except OSError as error:
                    if error.errno == errno.ELOOP:
                        continue
                    if not count and error.errno in _CLONE_UNAVAILABLE:
                        incompatible = True
                    else:
                        reason = f"Stopped sharing files. {error}"
                    break
        if count:
            _run_git(target, "update-index", "-q", "--refresh")
    except (OSError, subprocess.CalledProcessError) as error:
        reason = f"{reason} Could not finish sharing files. {error}".lstrip()
    if not count and not reason:
        if incompatible:
            return 0, "Breeze could not share files here. You can use the worktree as usual."
        reason = "No eligible files matched the checkout."
    return count, reason

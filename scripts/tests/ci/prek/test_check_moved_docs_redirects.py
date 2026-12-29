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
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

HOOK = Path(__file__).resolve().parents[3] / "ci/prek/check_moved_docs_redirects.py"


def test_hook_is_executable():
    assert os.access(HOOK, os.X_OK)


def run_git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True)


def write_file(repo: Path, path: str, text: str) -> None:
    file = repo / path
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(text, encoding="utf-8")


def run_hook(
    repo: Path, *filenames: str, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    git_env = {
        key: value
        for key, value in os.environ.items()
        if key not in {"PRE_COMMIT_FROM_REF", "PRE_COMMIT_TO_REF"}
    }
    return subprocess.run(
        [sys.executable, str(HOOK), *filenames],
        cwd=repo,
        env={**git_env, **(env or {})},
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    run_git(tmp_path, "init", "-q")
    run_git(tmp_path, "config", "user.email", "test@example.com")
    run_git(tmp_path, "config", "user.name", "Test")
    for path in (
        "airflow-core/docs/old.rst",
        "airflow-ctl/docs/old.rst",
        "chart/docs/old.rst",
        "providers/apache/spark/docs/old.rst",
        "deprecated-providers/example/docs/old.rst",
        "docker-stack-docs/old.rst",
        "providers-summary-docs/old.rst",
        "contributing-docs/old.rst",
        "misc/old.txt",
    ):
        write_file(tmp_path, path, f"Content for {path}\n")
    for path in ("airflow-core/docs/redirects.txt", "chart/docs/redirects.txt"):
        write_file(tmp_path, path, "# Redirects\n")
    run_git(tmp_path, "add", ".")
    run_git(tmp_path, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "initial")
    return tmp_path


def test_rename_without_redirect_fails(repo: Path):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")

    result = run_hook(repo, "airflow-core/docs/new.rst")

    assert result.returncode == 1
    assert "airflow-core/docs/redirects.txt" in result.stdout
    assert "old.rst" in result.stdout


def test_rename_with_staged_redirect_passes(repo: Path):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    write_file(repo, "airflow-core/docs/redirects.txt", "# Redirects\n\nold.rst new.rst\n")
    run_git(repo, "add", "airflow-core/docs/redirects.txt")

    result = run_hook(repo, "airflow-core/docs/new.rst")

    assert result.returncode == 0


def test_move_with_existing_redirect_passes(repo: Path):
    write_file(repo, "airflow-core/docs/redirects.txt", "old.rst nested/new.rst\n")
    run_git(repo, "add", "airflow-core/docs/redirects.txt")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "existing redirect")
    (repo / "airflow-core/docs/nested").mkdir()
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/nested/new.rst")

    result = run_hook(repo, "airflow-core/docs/nested/new.rst")

    assert result.returncode == 0


def test_nested_move_without_redirect_fails(repo: Path):
    (repo / "airflow-core/docs/nested").mkdir()
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/nested/new.rst")

    result = run_hook(repo)

    assert result.returncode == 1
    assert "Missing redirect for airflow-core/docs/old.rst" in result.stdout


@pytest.mark.parametrize("change", ["non-doc-rename", "doc-deletion", "non-doc-tree"])
def test_unrelated_changes_are_ignored(repo: Path, change: str):
    if change == "non-doc-rename":
        run_git(repo, "mv", "misc/old.txt", "misc/new.txt")
    elif change == "doc-deletion":
        run_git(repo, "rm", "airflow-core/docs/old.rst")
    else:
        run_git(repo, "mv", "contributing-docs/old.rst", "contributing-docs/new.rst")

    result = run_hook(repo)

    assert result.returncode == 0
    assert result.stdout == ""


@pytest.mark.parametrize(("redirect_tree", "expected"), [("chart/docs", 1), ("airflow-core/docs", 0)])
def test_cross_tree_move_uses_source_tree(repo: Path, redirect_tree: str, expected: int):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "chart/docs/new.rst")
    write_file(repo, f"{redirect_tree}/redirects.txt", "old.rst ../chart/new.rst\n")
    run_git(repo, "add", f"{redirect_tree}/redirects.txt")

    result = run_hook(repo, "chart/docs/new.rst")

    assert result.returncode == expected
    if expected:
        assert "airflow-core/docs/redirects.txt" in result.stdout


@pytest.mark.parametrize(
    "tree",
    [
        "airflow-ctl/docs",
        "chart/docs",
        "providers/apache/spark/docs",
        "deprecated-providers/example/docs",
        "docker-stack-docs",
        "providers-summary-docs",
    ],
)
def test_docs_tree_requires_redirect(repo: Path, tree: str):
    run_git(repo, "mv", f"{tree}/old.rst", f"{tree}/new.rst")

    result = run_hook(repo, f"{tree}/new.rst")

    assert result.returncode == 1
    assert f"{tree}/redirects.txt" in result.stdout


def test_provider_moved_to_deprecated_providers_keeps_its_urls(repo: Path):
    (repo / "deprecated-providers/apache/spark").mkdir(parents=True)
    run_git(repo, "mv", "providers/apache/spark/docs", "deprecated-providers/apache/spark/docs")

    result = run_hook(repo)

    assert result.returncode == 0


@pytest.mark.parametrize(
    ("redirects", "expected"),
    [("old.rst ../../other/stable/old.rst\n", 0), ("# Redirects\n", 1)],
)
def test_page_moved_out_of_deprecated_provider_needs_redirect_there(
    repo: Path, redirects: str, expected: int
):
    (repo / "providers/other/docs").mkdir(parents=True)
    run_git(repo, "mv", "providers/apache/spark/docs/old.rst", "providers/other/docs/old.rst")
    write_file(repo, "deprecated-providers/apache/spark/docs/redirects.txt", redirects)
    run_git(repo, "add", ".")

    result = run_hook(repo)

    assert result.returncode == expected
    if expected:
        assert "deprecated-providers/apache/spark/docs/redirects.txt" in result.stdout


def test_unstaged_redirect_does_not_cover_staged_move(repo: Path):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    write_file(repo, "airflow-core/docs/redirects.txt", "old.rst new.rst\n")

    result = run_hook(repo)

    assert result.returncode == 1


def test_comment_or_missing_target_is_not_a_redirect(repo: Path):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    write_file(repo, "airflow-core/docs/redirects.txt", "# old.rst new.rst\nold.rst\nold.rst\tnew.rst\n")
    run_git(repo, "add", "airflow-core/docs/redirects.txt")

    result = run_hook(repo)

    assert result.returncode == 1


def test_inline_comment_is_not_a_redirect_target(repo: Path):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    write_file(repo, "airflow-core/docs/redirects.txt", "old.rst # TODO\n")
    run_git(repo, "add", "airflow-core/docs/redirects.txt")

    result = run_hook(repo)

    assert result.returncode == 1
    assert "Missing redirect for airflow-core/docs/old.rst" in result.stdout


@pytest.mark.parametrize(
    ("redirects", "expected"),
    [("old.rst new.rst\nold.rst\n", 1), ("old.rst\nold.rst new.rst\n", 0)],
)
def test_last_redirect_entry_wins(repo: Path, redirects: str, expected: int):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    write_file(repo, "airflow-core/docs/redirects.txt", redirects)
    run_git(repo, "add", "airflow-core/docs/redirects.txt")

    result = run_hook(repo)

    assert result.returncode == expected


def test_git_show_failure_with_partial_output_fails_closed(repo: Path, tmp_path: Path):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    real_git = shutil.which("git")
    shim_dir = tmp_path / "bin"
    shim_dir.mkdir()
    shim = shim_dir / "git"
    shim.write_text(
        '#!/bin/sh\nif [ "$1" = "show" ] && [ "$2" = ":airflow-core/docs/redirects.txt" ]; then\n'
        '    printf "old.rst new.rst\\n"\n    exit 128\nfi\n'
        f'exec "{real_git}" "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(0o755)

    result = run_hook(repo, env={"PATH": f"{shim_dir}{os.pathsep}{os.environ['PATH']}"})

    assert result.returncode == 1
    assert "redirects.txt" in result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize(
    ("object_spec", "env"),
    [
        (":airflow-core/docs/redirects.txt", {}),
        (
            "HEAD:airflow-core/docs/redirects.txt",
            {"PRE_COMMIT_FROM_REF": "HEAD~1", "PRE_COMMIT_TO_REF": "HEAD"},
        ),
    ],
)
def test_git_show_failure_with_empty_stdout_fails_closed(
    repo: Path, tmp_path: Path, object_spec: str, env: dict[str, str]
):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    if env:
        run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "move")
    real_git = shutil.which("git")
    shim_dir = tmp_path / "bin"
    shim_dir.mkdir()
    shim = shim_dir / "git"
    shim.write_text(
        f'#!/bin/sh\nif [ "$1" = "show" ] && [ "$2" = "{object_spec}" ]; then\n'
        '    echo "fatal: test read failure" >&2\n'
        "    exit 128\nfi\n"
        f'exec "{real_git}" "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(0o755)

    result = run_hook(repo, env={"PATH": f"{shim_dir}{os.pathsep}{os.environ['PATH']}", **env})

    assert result.returncode == 1
    assert "Could not read airflow-core/docs/redirects.txt" in result.stderr
    assert "fatal: test read failure" in result.stderr
    assert result.stdout == ""


def test_git_failure_fails_closed(tmp_path: Path):
    result = run_hook(tmp_path)

    assert result.returncode == 1
    assert "git" in result.stderr.lower()


def test_git_executable_missing_fails_closed(repo: Path):
    result = run_hook(repo, env={"PATH": ""})

    assert result.returncode == 1
    assert "git" in result.stderr.lower()


def test_conflicted_redirects_file_fails_closed(repo: Path):
    main_branch = run_git(repo, "branch", "--show-current").stdout.strip()
    (repo / "airflow-core" / "docs" / "redirects.txt").write_text("old.rst new.rst\n", encoding="utf-8")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qam", "base redirects")
    run_git(repo, "branch", "other")
    (repo / "airflow-core" / "docs" / "redirects.txt").write_text("old.rst other.rst\n", encoding="utf-8")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qam", "main redirects")
    run_git(repo, "checkout", "-q", "other")
    (repo / "airflow-core" / "docs" / "redirects.txt").write_text("old.rst branch.rst\n", encoding="utf-8")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qam", "other redirects")
    run_git(repo, "checkout", "-q", main_branch)
    subprocess.run(["git", "merge", "other"], cwd=repo, check=False, capture_output=True, text=True)
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")

    result = run_hook(repo)

    assert result.returncode == 1
    assert "Could not read airflow-core/docs/redirects.txt" in result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize(
    ("probe_command", "env"),
    [
        ("ls-files", {}),
        ("ls-tree", {"PRE_COMMIT_FROM_REF": "HEAD~1", "PRE_COMMIT_TO_REF": "HEAD"}),
    ],
)
def test_entry_check_failure_fails_closed(
    repo: Path, tmp_path: Path, probe_command: str, env: dict[str, str]
):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    if env:
        run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "move")
    real_git = shutil.which("git")
    shim_dir = tmp_path / "bin"
    shim_dir.mkdir()
    shim = shim_dir / "git"
    shim.write_text(
        f'#!/bin/sh\nif [ "$1" = "{probe_command}" ]; then\n'
        '    echo "fatal: test probe failure" >&2\n'
        "    exit 128\nfi\n"
        f'exec "{real_git}" "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(0o755)

    result = run_hook(repo, env={"PATH": f"{shim_dir}{os.pathsep}{os.environ['PATH']}", **env})

    assert result.returncode == 1
    assert "Could not read airflow-core/docs/redirects.txt" in result.stderr
    assert "entry check failed: fatal: test probe failure" in result.stderr
    assert result.stdout == ""


@pytest.mark.parametrize(
    "env",
    [
        {},
        {"PRE_COMMIT_FROM_REF": "HEAD~1", "PRE_COMMIT_TO_REF": "HEAD"},
    ],
)
def test_redirects_file_as_directory_fails_closed(repo: Path, env: dict[str, str]):
    redirects = repo / "airflow-core" / "docs" / "redirects.txt"
    redirects.unlink()
    (redirects / "old.rst new.rst").parent.mkdir(parents=True)
    (redirects / "old.rst new.rst").write_text("", encoding="utf-8")
    run_git(repo, "add", "-A", "airflow-core/docs")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "redirects as directory")
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    if env:
        run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "move")

    result = run_hook(repo, env=env)

    assert result.returncode == 1
    assert "Could not read airflow-core/docs/redirects.txt" in result.stderr
    assert result.stdout == ""


def test_multiple_merge_bases_fails_closed(repo: Path):
    main_branch = run_git(repo, "branch", "--show-current").stdout.strip()
    run_git(repo, "branch", "side")
    run_git(repo, "checkout", "-q", "side")
    write_file(repo, "side.txt", "side\n")
    run_git(repo, "add", "side.txt")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "side")
    run_git(repo, "checkout", "-q", main_branch)
    write_file(repo, "main.txt", "main\n")
    run_git(repo, "add", "main.txt")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "main")
    main_tip = run_git(repo, "rev-parse", "HEAD").stdout.strip()
    run_git(repo, "-c", "core.hooksPath=/dev/null", "merge", "-q", "--no-ff", "side", "-m", "merge side")
    run_git(repo, "checkout", "-q", "side")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "merge", "-q", "--no-ff", main_tip, "-m", "merge main")

    result = run_hook(repo, env={"PRE_COMMIT_FROM_REF": main_branch, "PRE_COMMIT_TO_REF": "side"})

    assert result.returncode == 1
    assert "multiple merge bases" in result.stderr.lower()


def test_no_merge_base_fails_closed(repo: Path):
    main_branch = run_git(repo, "branch", "--show-current").stdout.strip()
    run_git(repo, "checkout", "-q", "--orphan", "orphan")
    run_git(repo, "rm", "-q", "-rf", ".")
    (repo / "other.txt").write_text("b\n", encoding="utf-8")
    run_git(repo, "add", ".")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "orphan")

    result = run_hook(repo, env={"PRE_COMMIT_FROM_REF": main_branch, "PRE_COMMIT_TO_REF": "orphan"})

    assert result.returncode == 1
    assert "no merge base" in result.stderr.lower()


def build_shallow_push_clone(tmp_path: Path, change: str) -> tuple[Path, str, str]:
    # CI push checks fetch the base commit and the tip with minimal depth, so
    # a push spanning several commits leaves no merge base in the clone even
    # though the base is an ancestor of the tip.
    origin = tmp_path / "origin"
    origin.mkdir()
    run_git(origin, "init", "-q")
    run_git(origin, "config", "user.email", "test@example.com")
    run_git(origin, "config", "user.name", "Test")
    run_git(origin, "config", "uploadpack.allowAnySHA1InWant", "true")
    write_file(origin, "airflow-core/docs/old.rst", "A page\n")
    write_file(origin, "airflow-core/docs/redirects.txt", "# Redirects\n")
    run_git(origin, "add", ".")
    run_git(origin, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "base")
    base = run_git(origin, "rev-parse", "HEAD").stdout.strip()
    if change == "unrelated":
        write_file(origin, "unrelated.txt", "one\n")
        run_git(origin, "add", ".")
    else:
        run_git(origin, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
        if change == "move-with-redirect":
            write_file(origin, "airflow-core/docs/redirects.txt", "# Redirects\n\nold.rst new.rst\n")
            run_git(origin, "add", "airflow-core/docs/redirects.txt")
    run_git(origin, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "second")
    write_file(origin, "unrelated2.txt", "two\n")
    run_git(origin, "add", ".")
    run_git(origin, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "tip")
    tip = run_git(origin, "rev-parse", "HEAD").stdout.strip()
    clone = tmp_path / "clone"
    subprocess.run(
        ["git", "clone", "-q", "--depth=1", f"file://{origin}", str(clone)],
        check=True,
        capture_output=True,
        text=True,
    )
    run_git(clone, "fetch", "-q", "--depth=1", "origin", base)
    return clone, base, tip


@pytest.mark.parametrize(
    ("change", "expected"),
    [("unrelated", 0), ("move-without-redirect", 1), ("move-with-redirect", 0)],
)
def test_shallow_clone_without_merge_base_checks_moves(tmp_path: Path, change: str, expected: int):
    clone, base, tip = build_shallow_push_clone(tmp_path, change)

    result = run_hook(clone, env={"PRE_COMMIT_FROM_REF": base, "PRE_COMMIT_TO_REF": tip})

    assert result.returncode == expected
    assert "no merge base" not in result.stderr.lower()
    if expected:
        assert "Missing redirect for airflow-core/docs/old.rst" in result.stdout


def test_shallow_probe_failure_fails_closed(tmp_path: Path):
    clone, base, tip = build_shallow_push_clone(tmp_path, "unrelated")
    real_git = shutil.which("git")
    shim_dir = tmp_path / "bin"
    shim_dir.mkdir()
    shim = shim_dir / "git"
    shim.write_text(
        '#!/bin/sh\nif [ "$1" = "rev-parse" ] && [ "$2" = "--is-shallow-repository" ]; then\n'
        '    echo "fatal: test shallow probe failure" >&2\n'
        "    exit 128\nfi\n"
        f'exec "{real_git}" "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(0o755)

    result = run_hook(
        clone,
        env={
            "PATH": f"{shim_dir}{os.pathsep}{os.environ['PATH']}",
            "PRE_COMMIT_FROM_REF": base,
            "PRE_COMMIT_TO_REF": tip,
        },
    )

    assert result.returncode == 1
    assert "no merge base" in result.stderr.lower()


def test_invalid_ref_fails_closed(repo: Path):
    result = run_hook(repo, env={"PRE_COMMIT_FROM_REF": "missing-ref", "PRE_COMMIT_TO_REF": "HEAD"})

    assert result.returncode == 1
    assert "git" in result.stderr.lower()
    assert "fatal" in result.stderr.lower()


def test_rename_with_spaces_is_detected(repo: Path):
    write_file(repo, "airflow-core/docs/old page.rst", "A page with spaces\n")
    run_git(repo, "add", "airflow-core/docs/old page.rst")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "add page")
    run_git(repo, "mv", "airflow-core/docs/old page.rst", "airflow-core/docs/new page.rst")
    shim_dir = repo / "bin"
    shim_dir.mkdir()
    show_marker = repo / "git-show-called"
    shim = shim_dir / "git"
    shim.write_text(
        '#!/bin/sh\nif [ "$1" = show ]; then\n'
        f"    : > {shlex.quote(str(show_marker))}\nfi\n"
        f'exec "{shutil.which("git")}" "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(0o755)

    result = run_hook(repo, env={"PATH": f"{shim_dir}{os.pathsep}{os.environ['PATH']}"})

    assert result.returncode == 1
    assert "old page.rst" in result.stdout
    assert "cannot be represented" in result.stdout
    assert "Missing redirect" not in result.stdout
    assert not show_marker.exists()


def test_repo_root_ending_in_space(tmp_path: Path):
    repo = tmp_path / "repo "
    repo.mkdir()
    run_git(repo, "init", "-q")
    run_git(repo, "config", "user.email", "test@example.com")
    run_git(repo, "config", "user.name", "Test")
    write_file(repo, "airflow-core/docs/old.rst", "A page\n")
    write_file(repo, "airflow-core/docs/redirects.txt", "old.rst new.rst\n")
    run_git(repo, "add", ".")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "initial")
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")

    result = run_hook(repo)

    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(("redirect_at_target", "expected"), [(False, 1), (True, 0)])
def test_ref_range_checks_renames_and_redirects_at_target(
    repo: Path, redirect_at_target: bool, expected: int
):
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    if redirect_at_target:
        write_file(repo, "airflow-core/docs/redirects.txt", "old.rst new.rst\n")
        run_git(repo, "add", "airflow-core/docs/redirects.txt")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "move")
    text = "# Redirects\n" if redirect_at_target else "old.rst new.rst\n"
    write_file(repo, "airflow-core/docs/redirects.txt", text)
    run_git(repo, "add", "airflow-core/docs/redirects.txt")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "change redirect")

    result = run_hook(repo, env={"PRE_COMMIT_FROM_REF": "HEAD~2", "PRE_COMMIT_TO_REF": "HEAD~1"})

    assert result.returncode == expected


def checkout_stale_branch(repo: Path) -> str:
    main_branch = run_git(repo, "branch", "--show-current").stdout.strip()
    run_git(repo, "branch", "feature")
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/new.rst")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "move on main")
    run_git(repo, "checkout", "-q", "feature")
    return main_branch


def test_move_on_from_ref_does_not_fail_stale_branch(repo: Path):
    main_branch = checkout_stale_branch(repo)

    result = run_hook(repo, env={"PRE_COMMIT_FROM_REF": main_branch, "PRE_COMMIT_TO_REF": "HEAD"})

    assert result.returncode == 0
    assert result.stdout == ""


def test_move_on_branch_still_fails_with_from_ref(repo: Path):
    main_branch = checkout_stale_branch(repo)
    run_git(repo, "mv", "airflow-core/docs/old.rst", "airflow-core/docs/branch-new.rst")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "move on branch")

    result = run_hook(repo, env={"PRE_COMMIT_FROM_REF": main_branch, "PRE_COMMIT_TO_REF": "HEAD"})

    assert result.returncode == 1
    assert (
        "Missing redirect for airflow-core/docs/old.rst -> airflow-core/docs/branch-new.rst" in result.stdout
    )


def test_missing_redirects_file_in_range_mode_reports_move(repo: Path):
    run_git(repo, "mv", "providers/apache/spark/docs/old.rst", "providers/apache/spark/docs/new.rst")
    run_git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qm", "move")

    result = run_hook(repo, env={"PRE_COMMIT_FROM_REF": "HEAD~1", "PRE_COMMIT_TO_REF": "HEAD"})

    assert result.returncode == 1
    assert "Missing redirect for providers/apache/spark/docs/old.rst" in result.stdout
    assert "Could not read" not in result.stderr

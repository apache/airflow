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

import subprocess
from pathlib import Path
from textwrap import dedent

import pytest
from ci.prek import check_no_new_transfer_operators as hook

TRANSFER = "providers/example/src/airflow/providers/example/transfers"
LEGACY_FILE = f"{TRANSFER}/legacy.py"
LEGACY = f"{LEGACY_FILE}::LegacyTransfer"
IMPLEMENTATION = """\
from airflow.sdk import BaseOperator

class LegacyTransfer(BaseOperator):
    def execute(self, context):
        return None
"""
WRAPPER = "from airflow.sdk import BaseOperator\nclass LegacyTransfer(BaseOperator):\n    pass\n"


def run_git(root: Path, *args: str) -> str:
    result = subprocess.run(["git", *args], cwd=root, capture_output=True, check=True, text=True)
    return result.stdout.strip()


def write(root: Path, path: str, contents: str) -> None:
    dest = root / path
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(dedent(contents), encoding="utf-8")


def commit(root: Path, message: str) -> str:
    run_git(root, "add", "-A")
    run_git(root, "commit", "-qm", message)
    return run_git(root, "rev-parse", "HEAD")


@pytest.fixture
def bootstrap(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    root.mkdir()
    run_git(root, "init", "-q")
    run_git(root, "config", "user.name", "Airflow Tests")
    run_git(root, "config", "user.email", "tests@example.org")
    monkeypatch.setattr(hook, "AIRFLOW_ROOT_PATH", root)
    monkeypatch.setattr(hook, "BOOTSTRAP_DIGEST", hook.get_bootstrap_digest({LEGACY}, ""))
    monkeypatch.delenv("PRE_COMMIT_FROM_REF", raising=False)
    monkeypatch.delenv("PUSH_BASE_COMMIT", raising=False)
    write(root, LEGACY_FILE, IMPLEMENTATION)
    commit(root, "Before the hook")
    write(root, hook.HOOK, "# Hook marker\n")
    write(root, hook.ALLOWLIST, f"# Bootstrap\n{LEGACY}\n")
    return root


@pytest.fixture
def installed(bootstrap):
    commit(bootstrap, "Install transfer hook")
    return bootstrap


def test_bootstrap_requires_original_entries(bootstrap, capsys):
    assert hook.main() == 0
    other = f"{TRANSFER}/other.py::LegacyTransfer"
    write(bootstrap, hook.ALLOWLIST, f"{other}\n")
    write(bootstrap, f"{TRANSFER}/other.py", IMPLEMENTATION)
    (bootstrap / LEGACY_FILE).unlink()
    run_git(bootstrap, "add", "-A")
    assert hook.main() == 1
    assert "First installation requires the verified AIP-132 exceptions" in capsys.readouterr().out
    commit(bootstrap, "Install a substituted exception")
    assert hook.main() == 1
    assert "The first committed exception list" in capsys.readouterr().out


def test_bootstrap_accepts_pruning_supported_by_verified_inventory(bootstrap, capsys):
    write(bootstrap, LEGACY_FILE, WRAPPER)
    write(bootstrap, hook.ALLOWLIST, "# Empty\n")
    assert hook.main() == 1
    assert "First installation requires the verified AIP-132 exceptions" in capsys.readouterr().out

    write(bootstrap, hook.ALLOWLIST, f"# Retired before installation: {LEGACY}\n")
    assert hook.main() == 0
    commit(bootstrap, "Install after retiring a verified exception")
    write(bootstrap, hook.ALLOWLIST, "# Empty\n")
    assert hook.main() == 0


def test_reports_all_local_execute_methods(installed, monkeypatch, capsys):
    monkeypatch.setenv("COLUMNS", "21")
    write(
        installed,
        f"{TRANSFER}/new.py",
        """\
        import airflow.sdk as sdk
        from .legacy import LegacyTransfer as Parent
        from . import legacy as legacy_module

        class Wrapper(Parent):
            pass

        class ForwardingOverride(Wrapper):
            def execute(self, context):
                return super().execute(context)

        class AsyncOverride(sdk.BaseOperator):
            async def execute(self, context):
                pass

        Aliased: type[Parent] = legacy_module.LegacyTransfer
        Aliased: type[Parent]

        class AnotherOverride(Aliased):
            def execute(self, context):
                pass

        class Assigned(Parent):
            execute = Parent.execute

        class Annotated(Parent):
            execute: object = Parent.execute

        class AnnotationOnly(Parent):
            other = Parent.execute
            execute: object

        class HelperOperator:
            def execute(self, context):
                pass
        """,
    )
    write(
        installed,
        LEGACY_FILE,
        IMPLEMENTATION + "\nclass AddedToExisting(LegacyTransfer):\n    def execute(self, context): ...\n",
    )
    other_provider = "providers/other/src/airflow/providers/other/transfers/legacy.py"
    write(installed, other_provider, IMPLEMENTATION)
    run_git(installed, "add", "-A")

    assert hook.main() == 1
    result = capsys.readouterr().out
    assert f"{TRANSFER}/new.py:9: ForwardingOverride defines its own execute." in result
    assert f"{TRANSFER}/new.py:13: AsyncOverride defines its own execute." in result
    assert f"{TRANSFER}/new.py:20: AnotherOverride defines its own execute." in result
    assert f"{LEGACY_FILE}:8: AddedToExisting defines its own execute." in result
    assert f"{other_provider}:4: LegacyTransfer defines its own execute." in result
    assert "Assigned defines its own execute" in result
    assert "Annotated defines its own execute" in result
    assert "AnnotationOnly" not in result
    assert "Wrapper" not in result
    assert "HelperOperator" not in result
    assert "shared hook contracts" in result
    assert "Reuse a shared transfer operator" in result
    assert (
        "https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/467436039/AIP-132+One+transfer+operator+on+hook+contracts"
        in result.splitlines()
    )
    assert "https://github.com/apache/airflow/issues/78297" in result.splitlines()


def test_resolves_repository_bases_without_importing_them(installed, capsys):
    write(
        installed,
        "task-sdk/src/airflow/sdk/__init__.py",
        "from airflow.sdk.bases import Sensor as BaseSensorOperator\n",
    )
    write(
        installed,
        "task-sdk/src/airflow/sdk/bases.py",
        "from airflow.sdk.bases.operator import BaseOperator\nclass Sensor(BaseOperator): pass\n",
    )
    write(
        installed,
        "providers/example/src/airflow/providers/example/operators/__init__.py",
        "from . import base as internal\n",
    )
    write(
        installed,
        "providers/example/src/airflow/providers/example/operators/base.py",
        """\
        try:
            from airflow.sdk import BaseSensorOperator as Task
        except ImportError:
            from old_airflow import AnOperator as Task

        raise RuntimeError("must never import providers")

        options = {"test": True}
        config.Alias = Task

        class Generic(Task):
            pass
        """,
    )
    write(
        installed,
        f"{TRANSFER}/sub/__init__.py",
        """\
        from ...operators import internal

        if True:
            class NestedTransfer(internal.Generic[int]):
                if True:
                    def execute(self, context): ...
        """,
    )
    run_git(installed, "add", "-A")
    assert hook.main() == 1
    assert f"{TRANSFER}/sub/__init__.py:6: NestedTransfer" in capsys.readouterr().out


def test_accepts_helpers_inherited_execution_and_out_of_scope_sources(installed):
    write(installed, f"{TRANSFER}/cycle.py", "from .wrapper import Candidate\n")
    write(
        installed,
        f"{TRANSFER}/wrapper.py",
        """\
        from typing import TYPE_CHECKING

        import airflow.sdk
        from .legacy import LegacyTransfer

        if TYPE_CHECKING:
            from .cycle import Candidate
        else:
            from collections import UserList as Candidate

        class Wrapper(LegacyTransfer):
            pass

        class Bare(airflow.sdk.BaseOperator):
            pass

        class BaseOperator:
            def execute(self):
                pass

        class CursorAdapter(BaseOperator):
            def execute(self):
                pass

        class Cursor(Candidate):
            def execute(self):
                pass
        """,
    )
    write(installed, "providers/example/tests/transfers/test_outside.py", IMPLEMENTATION)
    write(installed, "providers/example/src/airflow/providers/example/operators/ordinary.py", IMPLEMENTATION)
    run_git(installed, "add", "-A")
    assert hook.main() == 0


@pytest.mark.parametrize("delete_file", [True, False])
def test_requires_pruning_and_rejects_restoration(installed, delete_file, monkeypatch, capsys):
    if delete_file:
        (installed / LEGACY_FILE).unlink()
    else:
        write(installed, LEGACY_FILE, WRAPPER)
    run_git(installed, "add", "-A")
    assert hook.main() == 1
    assert LEGACY in capsys.readouterr().out

    write(installed, hook.ALLOWLIST, "# No remaining exceptions\n")
    pruned = commit(installed, "Retire the transfer implementation")
    assert hook.main() == 0

    run_git(installed, "revert", "--no-edit", pruned)
    write(installed, "README", "An unrelated subsequent commit")
    commit(installed, "Make the reintroduction an intermediate commit")
    for base in [None, pruned]:
        if base:
            monkeypatch.setenv("PRE_COMMIT_FROM_REF", base)
        assert hook.main() == 1
        result = capsys.readouterr().out
        assert "Remove new or retired exceptions" in result
        assert "LegacyTransfer defines its own execute" in result
        assert "For reverts or renames" in result


def test_equal_count_replacement_and_allowlist_only_edit(installed, capsys):
    new_file = f"{TRANSFER}/different.py"
    (installed / LEGACY_FILE).rename(installed / new_file)
    write(installed, hook.ALLOWLIST, f"{new_file}::LegacyTransfer\n")
    run_git(installed, "add", "-A")
    assert hook.main() == 1
    assert "Remove new or retired exceptions" in capsys.readouterr().out
    run_git(installed, "restore", "--source=HEAD", "--staged", "--worktree", LEGACY_FILE, new_file)
    write(installed, hook.ALLOWLIST, "# Attempts to drop a live exception\n")
    run_git(installed, "add", hook.ALLOWLIST)
    assert hook.main() == 1
    assert f"{LEGACY_FILE}:4: LegacyTransfer" in capsys.readouterr().out


@pytest.mark.parametrize("variable", ["PRE_COMMIT_FROM_REF", "PUSH_BASE_COMMIT"])
def test_fails_for_missing_comparison_ref(installed, monkeypatch, capsys, variable):
    monkeypatch.setenv(variable, "missing-ref")
    assert hook.main() == 1
    result = capsys.readouterr().out
    assert "missing-ref" in result
    assert "Fetch the comparison history" in result
    assert "Traceback" not in result


def test_shallow_checkout_rejects_a_retired_entry(installed, tmp_path, monkeypatch, capsys):
    write(installed, LEGACY_FILE, WRAPPER)
    write(installed, hook.ALLOWLIST, "# Empty\n")
    pruned = commit(installed, "Retire")
    write(installed, LEGACY_FILE, IMPLEMENTATION)
    write(installed, hook.ALLOWLIST, f"{LEGACY}\n")
    commit(installed, "Reintroduce")

    for depth in [1, 2]:
        shallow = tmp_path / f"shallow-{depth}"
        run_git(tmp_path, "clone", "--quiet", "--depth", str(depth), installed.as_uri(), str(shallow))
        monkeypatch.setattr(hook, "AIRFLOW_ROOT_PATH", shallow)
        assert hook.main() == 1
        result = capsys.readouterr().out
        assert "Fetch the comparison history" in result

    monkeypatch.setenv("PUSH_BASE_COMMIT", pruned)
    assert hook.main() == 1
    assert "Remove new or retired exceptions" in capsys.readouterr().out

    monkeypatch.delenv("PUSH_BASE_COMMIT")
    write(installed, "README", "An unrelated subsequent commit")
    commit(installed, "Hide retirement behind the shallow boundary")
    later = tmp_path / "later"
    run_git(tmp_path, "clone", "--quiet", "--depth=2", installed.as_uri(), str(later))
    monkeypatch.setattr(hook, "AIRFLOW_ROOT_PATH", later)
    assert hook.main() == 1
    assert "A shallow checkout requires a trusted comparison ref" in capsys.readouterr().out


def test_shallow_bootstrap_requires_complete_history(bootstrap, tmp_path, monkeypatch, capsys):
    run_git(bootstrap, "commit", "--allow-empty", "-qm", "Advance pre-install history")
    before_hook = run_git(bootstrap, "rev-parse", "HEAD")
    commit(bootstrap, "Install")
    clone = tmp_path / "clone"
    run_git(tmp_path, "clone", "--quiet", "--depth=2", bootstrap.as_uri(), str(clone))
    monkeypatch.setattr(hook, "AIRFLOW_ROOT_PATH", clone)

    assert hook.main() == 1
    assert "A shallow checkout requires a trusted comparison ref" in capsys.readouterr().out
    monkeypatch.setenv("PRE_COMMIT_FROM_REF", before_hook)
    assert hook.main() == 1
    assert f"No verifiable exception list at {before_hook}" in capsys.readouterr().out
    run_git(clone, "fetch", "--unshallow")
    assert hook.main() == 0


def test_disconnected_shallow_history_does_not_hide_complete_comparison(bootstrap, tmp_path):
    side = tmp_path / "side"
    run_git(tmp_path, "clone", "--quiet", bootstrap.as_uri(), str(side))
    run_git(side, "config", "user.name", "Airflow Tests")
    run_git(side, "config", "user.email", "tests@example.org")
    write(side, "README", "Unrelated shallow branch")
    commit(side, "Update unrelated branch")
    side_branch = tmp_path / "side-branch"
    run_git(tmp_path, "clone", "--quiet", "--depth=1", side.as_uri(), str(side_branch))
    run_git(bootstrap, "fetch", "--quiet", "--update-shallow", side_branch.as_uri(), "HEAD")
    assert run_git(bootstrap, "rev-parse", "--is-shallow-repository") == "true"
    assert hook.main() == 0


def test_missing_allowlist_after_installation_fails(installed, capsys):
    (installed / hook.ALLOWLIST).unlink()
    assert hook.main() == 1
    assert hook.ALLOWLIST in capsys.readouterr().out
    commit(installed, "Delete exception list")
    write(installed, hook.ALLOWLIST, f"{LEGACY}\n")
    assert hook.main() == 1
    assert "No verifiable exception list" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("contents", "message"),
    [
        ("invalid", "Expected provider path::class"),
        (f"{LEGACY}\n{LEGACY}\n", "remove any duplicates"),
        (f"{LEGACY}\n{TRANSFER}/first.py::Other\n", "Sort the entries"),
    ],
)
def test_rejects_malformed_allowlist(installed, capsys, contents, message):
    write(installed, hook.ALLOWLIST, contents)
    assert hook.main() == 1
    assert message in capsys.readouterr().out


def test_reports_invalid_source(installed, capsys):
    write(installed, LEGACY_FILE, "def broken(): [\n")
    assert hook.main() == 1
    result = capsys.readouterr().out
    assert "Cannot check provider transfers" in result
    assert "legacy.py, line 1" in result
    assert "Traceback" not in result


@pytest.mark.parametrize("base", ["Logic", "Indirect"])
def test_rejects_execute_inherited_from_plain_mixin(installed, capsys, base):
    write(
        installed,
        f"{TRANSFER}/logic.py",
        """\
        class Logic:
            def execute(self, context): ...
        class Indirect(Logic): pass
        """,
    )
    write(
        installed,
        f"{TRANSFER}/pair.py",
        f"""\
        from .logic import {base} as Mixin
        from .legacy import LegacyTransfer as Parent

        class Pair(Mixin, Parent): pass
        class Wrapper(Parent): pass
        """,
    )
    run_git(installed, "add", "-A")
    assert hook.main() == 1
    result = capsys.readouterr().out
    assert f"{TRANSFER}/pair.py:4: Pair inherits execute from non-operator" in result
    assert "logic.Logic" in result
    assert "Wrapper" not in result


@pytest.mark.parametrize("rename_class", [True, False])
def test_rename_follows_unchanged_execute_once(installed, rename_class, capsys):
    path = LEGACY_FILE if rename_class else f"{TRANSFER}/new.py"
    name = "Renamed" if rename_class else "LegacyTransfer"
    source = IMPLEMENTATION.replace("LegacyTransfer", name)
    (installed / LEGACY_FILE).unlink()
    write(installed, path, source.replace("return None", "return 1"))
    write(installed, hook.ALLOWLIST, f"# Renamed from {LEGACY}\n{path}::{name}\n")
    run_git(installed, "add", "-A")
    assert hook.main() == 1
    assert "Remove new or retired exceptions" in capsys.readouterr().out
    write(installed, path, source)
    assert hook.main() == 0
    commit(installed, "Rename transfer (#42)")
    write(installed, hook.ALLOWLIST, f"{path}::{name}\n")
    commit(installed, "Remove marker")
    assert hook.main() == 0
    write(installed, LEGACY_FILE, IMPLEMENTATION + (source if rename_class else ""))
    entries = sorted([f"{path}::{name}", LEGACY])
    write(
        installed,
        hook.ALLOWLIST,
        "".join(("# Revert #42, remigrate #99\n" if e == LEGACY else "") + e + "\n" for e in entries),
    )
    run_git(installed, "add", "-A")
    assert hook.main() == 1


def test_rename_cannot_duplicate_an_exception(installed):
    write(
        installed,
        LEGACY_FILE,
        IMPLEMENTATION.replace("LegacyTransfer", "First")
        + IMPLEMENTATION.replace("LegacyTransfer", "Second"),
    )
    write(
        installed,
        hook.ALLOWLIST,
        "".join(f"# Renamed from {LEGACY}\n{LEGACY_FILE}::{name}\n" for name in ("First", "Second")),
    )
    run_git(installed, "add", "-A")
    assert hook.main() == 1


@pytest.mark.parametrize("delete_file", [True, False])
def test_rollback_requires_exact_migration_and_tracking_issue(installed, capsys, delete_file):
    if delete_file:
        (installed / LEGACY_FILE).unlink()
    else:
        write(installed, LEGACY_FILE, WRAPPER)
    write(installed, hook.ALLOWLIST, "# Migrated\n")
    migration = commit(installed, "Use shared execution (#42)")
    run_git(installed, "revert", "--no-commit", migration)
    for marker in ["# Revert #42", "# Revert #41, remigrate #99", "# Revert #42, remigrate #42"]:
        write(installed, hook.ALLOWLIST, f"{marker}\n{LEGACY}\n")
        assert hook.main() == 1
    assert "remigrate" in capsys.readouterr().out
    write(installed, hook.ALLOWLIST, f"# Revert #42, remigrate #99\n{LEGACY}\n")
    write(installed, LEGACY_FILE, IMPLEMENTATION + "    def execute(self, context): ...\n")
    assert hook.main() == 1
    assert "Ambiguous execute" in capsys.readouterr().out
    write(installed, LEGACY_FILE, IMPLEMENTATION.replace("return None", "return 1"))
    assert hook.main() == 1
    write(installed, LEGACY_FILE, IMPLEMENTATION)
    assert hook.main() == 0
    commit(installed, "Revert migration")
    write(installed, hook.ALLOWLIST, f"{LEGACY}\n")
    commit(installed, "Remove marker")
    assert hook.main() == 0


def test_rollback_cannot_restore_only_the_entry(installed):
    write(installed, hook.ALLOWLIST, "# Dropped without migrating\n")
    commit(installed, "Remove exception (#42)")
    write(installed, hook.ALLOWLIST, f"# Revert #42, remigrate #99\n{LEGACY}\n")
    assert hook.main() == 1

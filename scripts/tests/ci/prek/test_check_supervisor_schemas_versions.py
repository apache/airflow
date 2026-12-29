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

import pytest
from ci.prek import check_supervisor_schemas_versions as hook

TARGET = "origin/main"
SCHEMA_FILE = hook.SUPERVISOR_SCHEMAS_PREFIX + "registry.py"


class Snapshots:
    """Stand-ins for the snapshot dumps; records which refs were dumped."""

    def __init__(
        self,
        monkeypatch,
        *,
        current: str,
        at: dict[str, str],
        base: str | None = None,
        versions_changed: bool = False,
    ):
        self.dumped: list[str] = []
        self.base_paths: tuple[str, ...] | None = None
        self._at = at
        monkeypatch.setattr(hook, "fetch_target_branch_ref", lambda: TARGET)
        monkeypatch.setattr(hook, "_has_schema", lambda ref: True)
        monkeypatch.setattr(hook, "dump_snapshot", lambda cwd: current)
        monkeypatch.setattr(hook, "snapshot_at", self._snapshot_at)
        monkeypatch.setattr(hook, "get_commit_base_ref", self._base_ref(base))
        monkeypatch.setattr(hook, "resolve_commit", lambda ref: ref)
        monkeypatch.setattr(hook, "changed_since_merge_base", lambda ref, *paths: versions_changed)

    def _base_ref(self, base: str | None):
        def get_commit_base_ref(*paths: str) -> str | None:
            self.base_paths = paths
            return base

        return get_commit_base_ref

    def _snapshot_at(self, ref: str) -> str:
        self.dumped.append(ref)
        if isinstance(snapshot := self._at[ref], Exception):
            raise snapshot
        return snapshot


def _run(monkeypatch, *files: str) -> int:
    monkeypatch.setattr("sys.argv", ["hook", *files])
    return hook.main()


def test_unrelated_change_passes(monkeypatch):
    snapshots = Snapshots(monkeypatch, current="new", at={})
    assert _run(monkeypatch, "README.md") == 0
    assert snapshots.dumped == []


def test_retry_policy_change_is_checked_like_a_schema_change(monkeypatch):
    snapshots = Snapshots(monkeypatch, current="new", at={TARGET: "old"})
    assert _run(monkeypatch, hook.RETRY_POLICY_PATH) == 1
    assert snapshots.dumped == [TARGET]


def test_change_with_version_update_passes(monkeypatch):
    snapshots = Snapshots(monkeypatch, current="new", at={})
    assert _run(monkeypatch, SCHEMA_FILE, hook.VERSIONS_PREFIX + "v2027_02_28.py") == 0
    assert snapshots.dumped == []


def test_versions_changed_on_branch_passes(monkeypatch):
    snapshots = Snapshots(monkeypatch, current="new", at={}, versions_changed=True)
    assert _run(monkeypatch, SCHEMA_FILE) == 0
    assert snapshots.dumped == []


def test_target_without_schema_package_passes(monkeypatch):
    snapshots = Snapshots(monkeypatch, current="new", at={})
    monkeypatch.setattr(hook, "_has_schema", lambda ref: False)
    assert _run(monkeypatch, SCHEMA_FILE) == 0
    assert snapshots.dumped == []


class TestWithoutBase:
    def test_matching_target_passes(self, monkeypatch):
        snapshots = Snapshots(monkeypatch, current="same", at={TARGET: "same"})
        assert _run(monkeypatch, SCHEMA_FILE) == 0
        assert snapshots.dumped == [TARGET]

    def test_differing_target_fails(self, monkeypatch):
        snapshots = Snapshots(monkeypatch, current="new", at={TARGET: "old"})
        assert _run(monkeypatch, SCHEMA_FILE) == 1
        assert snapshots.dumped == [TARGET]


class TestWithBase:
    def test_base_is_checked_for_the_hook_files_only(self, monkeypatch):
        snapshots = Snapshots(monkeypatch, current="new", at={"HEAD": "new"}, base="HEAD")
        assert _run(monkeypatch, SCHEMA_FILE, hook.TASK_SDK_COMMS_PATH, "README.md") == 0
        assert snapshots.base_paths == (SCHEMA_FILE, hook.TASK_SDK_COMMS_PATH)

    def test_unchanged_since_base_passes_without_target(self, monkeypatch, capsys):
        snapshots = Snapshots(monkeypatch, current="new", at={"HEAD": "new"}, base="HEAD")
        assert _run(monkeypatch, SCHEMA_FILE) == 0
        assert snapshots.dumped == ["HEAD"]
        assert "unchanged since HEAD" in capsys.readouterr().out

    def test_changed_since_base_but_matching_target_passes(self, monkeypatch):
        snapshots = Snapshots(monkeypatch, current="same", at={"HEAD": "other", TARGET: "same"}, base="HEAD")
        assert _run(monkeypatch, SCHEMA_FILE) == 0
        assert snapshots.dumped == ["HEAD", TARGET]

    def test_changed_since_base_and_target_fails(self, monkeypatch):
        snapshots = Snapshots(monkeypatch, current="new", at={"HEAD": "old", TARGET: "old"}, base="HEAD")
        assert _run(monkeypatch, SCHEMA_FILE) == 1
        assert snapshots.dumped == ["HEAD", TARGET]

    def test_base_at_target_commit_is_dumped_once(self, monkeypatch):
        snapshots = Snapshots(monkeypatch, current="new", at={TARGET: "old"}, base=TARGET)
        assert _run(monkeypatch, SCHEMA_FILE) == 1
        assert snapshots.dumped == [TARGET]

    def test_base_dump_failure_falls_back_to_target(self, monkeypatch):
        snapshots = Snapshots(
            monkeypatch, current="new", at={"HEAD": RuntimeError("boom"), TARGET: "old"}, base="HEAD"
        )
        assert _run(monkeypatch, SCHEMA_FILE) == 1
        assert snapshots.dumped == ["HEAD", TARGET]

    @pytest.mark.parametrize(("target_snapshot", "expected"), [("new", 0), ("old", 1)])
    def test_base_without_schema_package_is_skipped(self, monkeypatch, target_snapshot, expected):
        snapshots = Snapshots(monkeypatch, current="new", at={TARGET: target_snapshot}, base="HEAD")
        monkeypatch.setattr(hook, "_has_schema", lambda ref: ref == TARGET)
        assert _run(monkeypatch, SCHEMA_FILE) == expected
        assert snapshots.dumped == [TARGET]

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

from typing import Any

from ci.prek import check_execution_api_versions as hook

TARGET = "origin/main"
DATAMODEL_FILE = hook.DATAMODELS_PREFIX + "taskinstance.py"
OLD: dict[str, Any] = {"paths": {"/old": {}}}
NEW: dict[str, Any] = {"paths": {"/new": {}}}


class Schemas:
    """Stand-ins for the schema generation; records which refs were generated."""

    def __init__(
        self,
        monkeypatch,
        *,
        current: dict,
        at: dict[str, dict | Exception],
        base: str | None = None,
        versions_changed: bool = False,
    ):
        self.generated: list[str] = []
        self.base_paths: tuple[str, ...] | None = None
        self._at = at
        monkeypatch.setattr(hook, "fetch_target_branch_ref", lambda: TARGET)
        monkeypatch.setattr(hook, "generate_schema", lambda cwd: current)
        monkeypatch.setattr(hook, "schema_at", self._schema_at)
        monkeypatch.setattr(hook, "get_commit_base_ref", self._base_ref(base))
        monkeypatch.setattr(hook, "resolve_commit", lambda ref: ref)
        monkeypatch.setattr(hook, "changed_since_merge_base", lambda ref, *paths: versions_changed)

    def _base_ref(self, base: str | None):
        def get_commit_base_ref(*paths: str) -> str | None:
            self.base_paths = paths
            return base

        return get_commit_base_ref

    def _schema_at(self, ref: str) -> dict:
        self.generated.append(ref)
        if isinstance(schema := self._at[ref], Exception):
            raise schema
        return schema


def _run(monkeypatch, *files: str) -> int:
    monkeypatch.setattr("sys.argv", ["hook", *files])
    return hook.main()


def test_unrelated_change_passes(monkeypatch):
    schemas = Schemas(monkeypatch, current=NEW, at={})
    assert _run(monkeypatch, "README.md") == 0
    assert schemas.generated == []


def test_change_with_version_update_passes(monkeypatch):
    schemas = Schemas(monkeypatch, current=NEW, at={})
    assert _run(monkeypatch, DATAMODEL_FILE, hook.VERSIONS_PREFIX + "v2027_02_28.py") == 0
    assert schemas.generated == []


def test_versions_changed_on_branch_passes(monkeypatch):
    schemas = Schemas(monkeypatch, current=NEW, at={}, versions_changed=True)
    assert _run(monkeypatch, DATAMODEL_FILE) == 0
    assert schemas.generated == []


def test_non_semantic_difference_passes(monkeypatch):
    schemas = Schemas(monkeypatch, current={**OLD, "info": {"version": "2"}}, at={TARGET: OLD})
    assert _run(monkeypatch, DATAMODEL_FILE) == 0
    assert schemas.generated == [TARGET]


class TestWithoutBase:
    def test_differing_target_fails(self, monkeypatch):
        schemas = Schemas(monkeypatch, current=NEW, at={TARGET: OLD})
        assert _run(monkeypatch, DATAMODEL_FILE) == 1
        assert schemas.generated == [TARGET]

    def test_target_generation_failure_fails(self, monkeypatch, capsys):
        schemas = Schemas(monkeypatch, current=NEW, at={TARGET: RuntimeError("boom")})
        assert _run(monkeypatch, DATAMODEL_FILE) == 1
        assert schemas.generated == [TARGET]
        assert "require corresponding changes in versions" in capsys.readouterr().out


class TestWithBase:
    def test_base_is_checked_for_the_hook_files_only(self, monkeypatch):
        schemas = Schemas(monkeypatch, current=NEW, at={"HEAD": NEW}, base="HEAD")
        init_file = hook.DATAMODELS_PREFIX + "__init__.py"
        assert _run(monkeypatch, DATAMODEL_FILE, init_file, "README.md") == 0
        assert schemas.base_paths == (DATAMODEL_FILE,)

    def test_unchanged_since_base_passes_without_target(self, monkeypatch, capsys):
        schemas = Schemas(monkeypatch, current=NEW, at={"HEAD": NEW}, base="HEAD")
        assert _run(monkeypatch, DATAMODEL_FILE) == 0
        assert schemas.generated == ["HEAD"]
        assert "unchanged since HEAD" in capsys.readouterr().out

    def test_changed_since_base_but_matching_target_passes(self, monkeypatch):
        schemas = Schemas(monkeypatch, current=NEW, at={"HEAD": OLD, TARGET: NEW}, base="HEAD")
        assert _run(monkeypatch, DATAMODEL_FILE) == 0
        assert schemas.generated == ["HEAD", TARGET]

    def test_changed_since_base_and_target_fails(self, monkeypatch):
        schemas = Schemas(monkeypatch, current=NEW, at={"HEAD": OLD, TARGET: OLD}, base="HEAD")
        assert _run(monkeypatch, DATAMODEL_FILE) == 1
        assert schemas.generated == ["HEAD", TARGET]

    def test_base_at_target_commit_is_generated_once(self, monkeypatch):
        schemas = Schemas(monkeypatch, current=NEW, at={TARGET: OLD}, base=TARGET)
        assert _run(monkeypatch, DATAMODEL_FILE) == 1
        assert schemas.generated == [TARGET]

    def test_base_generation_failure_falls_back_to_target(self, monkeypatch):
        schemas = Schemas(
            monkeypatch, current=NEW, at={"HEAD": RuntimeError("boom"), TARGET: NEW}, base="HEAD"
        )
        assert _run(monkeypatch, DATAMODEL_FILE) == 0
        assert schemas.generated == ["HEAD", TARGET]

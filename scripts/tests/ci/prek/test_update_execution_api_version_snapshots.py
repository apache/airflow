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

import json

import pytest
from ci.prek import (
    check_execution_api_versions as version_check,
    execution_api_schema_snapshot as shared,
    update_execution_api_version_snapshots as snapshots,
)

OLD = "2025-04-11"
MIDDLE = "2026-12-01"
NEWEST = "2027-02-28"


def _schema(path: str) -> dict:
    return {"openapi": "3.1.0", "paths": {path: {}}}


def _write(directory, version, schema):
    path = directory / shared.snapshot_name(version)
    path.write_text(shared.render_snapshot(schema))
    return path


def test_render_snapshot_drops_info_and_servers_and_sorts_keys():
    rendered = shared.render_snapshot(
        {
            "servers": [{"url": "http://localhost"}],
            "info": {"title": "Airflow", "version": "2026-10-30"},
            "paths": {"/b": {}, "/a": {}},
        }
    )
    loaded = json.loads(rendered)
    assert "info" not in loaded
    assert "servers" not in loaded
    assert list(loaded["paths"]) == ["/a", "/b"]
    assert rendered.endswith("\n")


def test_describe_schema_diff_names_paths_and_schemas():
    before = {
        "paths": {"/keep": {"get": {"operationId": "a"}}, "/gone": {}},
        "components": {"schemas": {"Same": {"type": "object"}, "Edited": {"type": "object"}}},
    }
    after = {
        "paths": {"/keep": {"get": {"operationId": "b"}}, "/added": {}},
        "components": {"schemas": {"Same": {"type": "object"}, "Edited": {"type": "string"}}},
        "openapi": "3.1.0",
    }
    text = shared.describe_schema_diff(before, after)
    assert "path changed: /keep" in text
    assert "path removed: /gone" in text
    assert "path added: /added" in text
    assert "schema changed: Edited" in text
    assert "Same" not in text
    assert "field changed: openapi" in text


def test_describe_schema_diff_stops_after_the_limit():
    before = {"paths": {f"/{index}": {} for index in range(shared.DIFF_LIMIT + 5)}}
    text = shared.describe_schema_diff(before, {"paths": {}})
    assert text.splitlines()[-1] == "... 5 more"
    assert len([line for line in text.splitlines() if line.startswith("path removed:")]) == shared.DIFF_LIMIT


def test_version_check_hook_normalizes_like_the_shared_module():
    schema = {"info": {}, "servers": [], "paths": {"/b": {}, "/a": {}}}
    assert version_check.normalize_schema(schema) == shared.normalize_schema(schema)
    assert "info" not in version_check.normalize_schema(schema)


def test_creates_a_missing_snapshot_for_a_released_version(tmp_path):
    changes = snapshots.plan_snapshot_updates({OLD: _schema("/old"), NEWEST: _schema("/new")}, tmp_path)

    assert [(change.version, change.action) for change in changes] == [(OLD, "write")]
    assert snapshots.apply_snapshot_updates(changes) == 1
    assert json.loads((tmp_path / shared.snapshot_name(OLD)).read_text())["paths"] == {"/old": {}}


def test_released_means_every_version_except_the_newest(tmp_path):
    schemas = {OLD: _schema("/a"), MIDDLE: _schema("/b"), NEWEST: _schema("/c")}

    changes = snapshots.plan_snapshot_updates(schemas, tmp_path)

    assert sorted(change.version for change in changes) == [OLD, MIDDLE]


def test_never_rewrites_a_matching_released_snapshot(tmp_path):
    path = _write(tmp_path, OLD, _schema("/old"))
    before = path.read_text()

    changes = snapshots.plan_snapshot_updates({OLD: _schema("/old"), NEWEST: _schema("/new")}, tmp_path)

    assert changes == []
    assert snapshots.apply_snapshot_updates(changes) == 0
    assert path.read_text() == before


def test_changed_released_version_fails_and_keeps_its_snapshot(tmp_path):
    path = _write(tmp_path, OLD, _schema("/old"))
    before = path.read_text()
    changed = {**_schema("/new"), "info": {"title": "ignored"}, "servers": [{"url": "http://localhost"}]}

    changes = snapshots.plan_snapshot_updates({OLD: changed, NEWEST: _schema("/x")}, tmp_path)

    assert [(change.action, change.detail) for change in changes] == [("refuse", "changed")]
    assert snapshots.apply_snapshot_updates(changes) == 1
    assert path.read_text() == before


def test_newest_version_gets_no_snapshot(tmp_path):
    changes = snapshots.plan_snapshot_updates({NEWEST: _schema("/new")}, tmp_path)

    assert changes == []
    assert snapshots.apply_snapshot_updates(changes) == 0
    assert list(tmp_path.iterdir()) == []


def test_deletes_a_snapshot_for_the_newest_version(tmp_path):
    _write(tmp_path, OLD, _schema("/old"))
    stale = _write(tmp_path, NEWEST, _schema("/new"))

    changes = snapshots.plan_snapshot_updates({OLD: _schema("/old"), NEWEST: _schema("/new")}, tmp_path)

    assert [(change.version, change.action) for change in changes] == [(NEWEST, "delete")]
    assert snapshots.apply_snapshot_updates(changes) == 1
    assert not stale.exists()


def test_deletes_a_snapshot_for_a_version_no_longer_in_the_bundle(tmp_path):
    _write(tmp_path, OLD, _schema("/old"))
    removed = _write(tmp_path, MIDDLE, _schema("/gone"))

    changes = snapshots.plan_snapshot_updates({OLD: _schema("/old"), NEWEST: _schema("/new")}, tmp_path)

    assert [(change.action, change.detail) for change in changes] == [("delete", "removed version")]
    assert snapshots.apply_snapshot_updates(changes) == 1
    assert not removed.exists()


def test_generate_schemas_requests_every_version(monkeypatch, tmp_path):
    captured = {}

    class _Result:
        returncode = 0
        stdout = '{"2026-12-01": {"openapi": "3.1.0", "paths": {}}}\n'
        stderr = ""

    def fake_run(cmd, **kwargs):
        captured["cmd"] = cmd
        captured["cwd"] = kwargs.get("cwd")
        return _Result()

    monkeypatch.setattr(snapshots.subprocess, "run", fake_run)

    assert snapshots.generate_schemas(tmp_path) == {"2026-12-01": {"openapi": "3.1.0", "paths": {}}}
    assert "--all" in captured["cmd"]
    assert "--frozen" in captured["cmd"]
    assert "--no-dev" in captured["cmd"]
    assert captured["cwd"] == tmp_path


def test_generate_schemas_rejects_an_empty_payload(monkeypatch, tmp_path):
    class _Result:
        returncode = 0
        stdout = "{}"
        stderr = ""

    monkeypatch.setattr(snapshots.subprocess, "run", lambda *args, **kwargs: _Result())

    with pytest.raises(RuntimeError, match="did not return any versions"):
        snapshots.generate_schemas(tmp_path)


def test_generate_schemas_includes_stderr_when_generation_fails(monkeypatch, tmp_path):
    class _Result:
        returncode = 1
        stdout = ""
        stderr = "boom"

    monkeypatch.setattr(snapshots.subprocess, "run", lambda *args, **kwargs: _Result())

    with pytest.raises(RuntimeError, match="boom"):
        snapshots.generate_schemas(tmp_path)


def test_main_returns_error_when_generation_fails(monkeypatch):
    def fail(cwd):
        raise RuntimeError("boom")

    monkeypatch.setattr(snapshots, "generate_schemas", fail)

    assert snapshots.main() == 1

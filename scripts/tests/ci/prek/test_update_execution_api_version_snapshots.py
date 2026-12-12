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
from datetime import date

import pytest
from ci.prek import update_execution_api_version_snapshots as snapshots

TODAY = date(2026, 11, 30)


@pytest.mark.parametrize(
    ("version", "today", "released"),
    [
        ("2026-10-30", "2026-11-30", True),
        ("2026-11-30", "2026-11-30", True),
        ("2026-12-01", "2026-11-30", False),
        ("2027-02-28", "2026-11-30", False),
    ],
)
def test_version_is_released_on_or_before_today(version, today, released):
    assert snapshots.is_released_version(version, today=date.fromisoformat(today)) is released


def test_non_date_version_is_rejected():
    with pytest.raises(ValueError, match="Unexpected Execution API version"):
        snapshots.is_released_version("unversioned", today=TODAY)


def test_render_snapshot_drops_info_and_servers_and_sorts_keys():
    rendered = snapshots.render_snapshot(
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
    text = snapshots.describe_schema_diff(before, after)
    assert "path changed: /keep" in text
    assert "path removed: /gone" in text
    assert "path added: /added" in text
    assert "schema changed: Edited" in text
    assert "Same" not in text
    assert "field changed: openapi" in text


def test_describe_schema_diff_stops_after_the_limit():
    before = {"paths": {f"/{index}": {} for index in range(snapshots.DIFF_LIMIT + 5)}}
    text = snapshots.describe_schema_diff(before, {"paths": {}})
    assert text.splitlines()[-1] == "... 5 more"
    assert (
        len([line for line in text.splitlines() if line.startswith("path removed:")]) == snapshots.DIFF_LIMIT
    )


def test_refuses_to_rewrite_released_snapshot(tmp_path):
    version = "2025-04-11"
    original = {"openapi": "3.1.0", "paths": {"/old": {"get": {}}}}
    path = tmp_path / snapshots.snapshot_name(version)
    path.write_text(snapshots.render_snapshot(original))
    changed = {
        "openapi": "3.1.0",
        "paths": {"/new": {"get": {}}},
        "info": {"title": "ignored"},
        "servers": [{"url": "http://localhost"}],
    }

    changes = snapshots.plan_snapshot_updates({version: changed}, tmp_path, today=TODAY)

    assert changes[0].action == "refuse"
    assert changes[0].detail == "changed"
    assert snapshots.apply_snapshot_updates(changes) == 1
    assert json.loads(path.read_text()) == original


def test_does_not_create_a_missing_released_snapshot(tmp_path):
    version = "2025-04-11"
    changes = snapshots.plan_snapshot_updates(
        {version: {"openapi": "3.1.0", "paths": {}}},
        tmp_path,
        today=TODAY,
    )

    assert changes[0].action == "refuse"
    assert changes[0].detail == "missing"
    assert snapshots.apply_snapshot_updates(changes) == 1
    assert list(tmp_path.iterdir()) == []


def test_rewrites_an_unreleased_snapshot(tmp_path):
    version = "2026-12-01"
    path = tmp_path / snapshots.snapshot_name(version)
    path.write_text(snapshots.render_snapshot({"openapi": "3.1.0", "paths": {"/old": {}}}))
    updated = {"openapi": "3.1.0", "paths": {"/new": {}}}

    changes = snapshots.plan_snapshot_updates({version: updated}, tmp_path, today=TODAY)

    assert changes[0].action == "write"
    assert changes[0].released is False
    assert snapshots.apply_snapshot_updates(changes) == 1
    assert json.loads(path.read_text())["paths"] == {"/new": {}}


def test_creates_a_missing_unreleased_snapshot(tmp_path):
    version = "2027-02-28"
    changes = snapshots.plan_snapshot_updates(
        {version: {"openapi": "3.1.0", "paths": {}}},
        tmp_path,
        today=TODAY,
    )

    assert snapshots.apply_snapshot_updates(changes) == 1
    written = tmp_path / snapshots.snapshot_name(version)
    assert json.loads(written.read_text()) == {"openapi": "3.1.0", "paths": {}}


def test_matching_snapshot_is_left_alone(tmp_path):
    version = "2026-10-30"
    schema = {"openapi": "3.1.0", "paths": {"/x": {}}}
    path = tmp_path / snapshots.snapshot_name(version)
    path.write_text(snapshots.render_snapshot(schema))

    changes = snapshots.plan_snapshot_updates({version: schema}, tmp_path, today=TODAY)

    assert changes[0].action == "ok"
    assert snapshots.apply_snapshot_updates(changes) == 0
    assert json.loads(path.read_text()) == schema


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

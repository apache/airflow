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

import re

import pytest
from cadwyn_core import (
    HeadVersion,
    Version,
    VersionBundle,
    VersionChange,
    convert_request_to_next_version_for,
    convert_response_to_previous_version_for,
)
from pydantic import ValidationError

from airflow.sdk.importers.yaml_importer import migrator
from airflow.sdk.importers.yaml_importer.models import DagDocument, Task

HEAD_SCHEMA = migrator.schema_from_version("2027-02-28")


class _RenameOwnerAttr(VersionChange):
    """
    Test-only fake version change.

    This changes an attribute from ``owner_old`` to ``owner``.
    """

    description = __doc__
    instructions_to_migrate_to_previous_version = ()

    @convert_request_to_next_version_for(DagDocument)  # type: ignore[arg-type]
    def _move(request):
        if "owner_old" in request.body:
            request.body["owner"] = request.body.pop("owner_old")


_SYNTH_BUNDLE = VersionBundle(HeadVersion(), Version("2027-06-01", _RenameOwnerAttr), Version("2026-10-30"))


def _migrate(m, date, **extra):
    body = {"$schema": migrator.schema_from_version(date), "dag_id": "d", "tasks": [], **extra}
    return m.resolve_and_migrate(body)


@pytest.mark.parametrize(
    ("schema", "expected"),
    [
        pytest.param(migrator.schema_from_version("2026-10-30"), "2026-10-30", id="canonical-url"),
        pytest.param("2026-10-30", None, id="bare-date"),
        pytest.param("garbage-2026-10-30.json", None, id="date-in-junk"),
        pytest.param("https://mirror.example/schemas/dag/2026-10-30.json", None, id="wrong-host"),
        pytest.param("", None, id="empty"),
    ],
)
def test_version_from_schema_requires_canonical_url(schema, expected):
    assert migrator.version_from_schema(schema) == expected


def test_exact_version_pin_migrates_from_that_version():
    # Observed through the converter: it runs only when the pinned (exact) version is older than head.
    m = migrator.DagDocumentMigrator(_SYNTH_BUNDLE)
    assert _migrate(m, "2026-10-30", owner_old="t").model_extra["owner"] == "t"  # older version -> migrates
    # head-pinned: resolved source == head, so no converter runs
    at_head = _migrate(m, "2027-06-01", owner_old="t")
    assert at_head.model_extra.get("owner_old") == "t"
    assert "owner" not in at_head.model_extra


@pytest.mark.parametrize(
    "schema_value",
    [
        pytest.param(migrator.schema_from_version("2099-01-01"), id="newer-than-head"),
        pytest.param(migrator.schema_from_version("2020-01-01"), id="older-than-oldest"),
        pytest.param(migrator.schema_from_version("2027-03-01"), id="between-versions"),
        pytest.param("not-a-version", id="junk"),
        pytest.param("http://airflow.apache.org/schemas/dag/2026-10-30.json", id="wrong-scheme"),
        pytest.param("2026-10-30", id="bare-date"),
    ],
)
def test_unknown_is_rejected(schema_value):
    m = migrator.DagDocumentMigrator(_SYNTH_BUNDLE)
    with pytest.raises(ValueError, match=r"not valid|is not a canonical schema URL"):
        m.resolve_and_migrate({"$schema": schema_value, "dag_id": "d", "tasks": []})


def test_migrator_rejects_converter_for_non_dagdocument_model():
    class _ConvertTask(VersionChange):
        "test-only: a converter keyed on a nested model the migrator does not drive."

        description = __doc__
        instructions_to_migrate_to_previous_version = ()

        @convert_request_to_next_version_for(Task)  # type: ignore[arg-type]
        def _noop(request):
            pass

    bundle = VersionBundle(HeadVersion(), Version("2027-06-01", _ConvertTask), Version("2026-10-30"))
    with pytest.raises(RuntimeError, match=r"_ConvertTask:.*only whole-document DagDocument converters"):
        migrator.DagDocumentMigrator(bundle)


def test_migrator_rejects_non_request_instructions():
    class _ConvertResponse(VersionChange):
        "test-only: a response converter the migrator does not apply."

        description = __doc__
        instructions_to_migrate_to_previous_version = ()

        @convert_response_to_previous_version_for(DagDocument)  # type: ignore[arg-type]
        def _noop(response):
            pass

    bundle = VersionBundle(HeadVersion(), Version("2027-06-01", _ConvertResponse), Version("2026-10-30"))
    with pytest.raises(RuntimeError, match="_ConvertResponse: unsupported cadwyn instructions"):
        migrator.DagDocumentMigrator(bundle)


def test_known_version_does_not_warn(recwarn):
    m = migrator.DagDocumentMigrator(_SYNTH_BUNDLE)
    _migrate(m, "2026-10-30")
    _migrate(m, "2027-06-01")
    assert not recwarn.list, "exact known versions must not warn"


def test_head_document_is_validated_without_migration():
    body = {"$schema": HEAD_SCHEMA, "dag_id": "d", "tasks": []}
    assert migrator.get_migrator().resolve_and_migrate(body) == DagDocument.model_validate(body)


def _migrate_from_2026_10_30(**extra):
    body = {"$schema": migrator.schema_from_version("2026-10-30"), "dag_id": "d", **extra}
    return migrator.get_migrator().resolve_and_migrate(body).model_dump(by_alias=True, exclude_unset=True)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param({"$x": {"task": "a", "key": "k"}}, {"$x": "a", "key": "k"}, id="x-keyed"),
        pytest.param({"$xcom": {"task": "a", "key": "k"}}, {"$x": "a", "key": "k"}, id="xcom-keyed"),
        pytest.param({"$x": {"task": "a"}}, {"$x": "a"}, id="x-task-only"),
        pytest.param({"$x": {"task": "a", "key": None}}, {"$x": "a"}, id="x-null-key"),
        pytest.param({"$x": "a"}, {"$x": "a"}, id="x-short-unchanged"),
        pytest.param([1, {"$x": {"task": "a", "key": "k"}}], [1, {"$x": "a", "key": "k"}], id="in-list"),
        pytest.param(
            {"env": {"V": {"$x": {"task": "a", "key": "k"}}}},
            {"env": {"V": {"$x": "a", "key": "k"}}},
            id="in-mapping",
        ),
        pytest.param(
            {"$const": {"$x": {"task": "a", "key": "k"}}},
            {"$const": {"$x": {"task": "a", "key": "k"}}},
            id="const-untouched",
        ),
    ],
)
def test_2027_02_28_flattens_keyed_xcom_in_tasks(old, new):
    out = _migrate_from_2026_10_30(tasks=[{"id": "a"}, {"id": "t", "with": {"v": old}}])
    assert out["tasks"] == [{"id": "a"}, {"id": "t", "with": {"v": new}}]


@pytest.mark.parametrize("old", [{"$x": {"task": "a"}}, {"$x": {"task": "a", "key": None}}])
def test_2027_02_28_flattens_xcom_in_run(old):
    # A 'run:' task binds only a top-level return-value XCom, so no keyed form survives HEAD's checks.
    out = _migrate_from_2026_10_30(tasks=[{"id": "a"}, {"id": "t", "run": {"v": old}}])
    assert out["tasks"] == [{"id": "a"}, {"id": "t", "run": {"v": {"$x": "a"}}}]


@pytest.mark.parametrize("field", ["with", "run"])
def test_2027_02_28_rejects_invalid_operand_against_its_own_version(field):
    with pytest.raises(ValidationError, match=rf"tasks\.1\.task\.{field}\.v\.\$x\.target\._KeyedXComOperand"):
        _migrate_from_2026_10_30(
            tasks=[{"id": "a"}, {"id": "t", field: {"v": {"$x": {"task": "a", "nope": 1}}}}]
        )


@pytest.mark.parametrize(
    "task",
    [
        pytest.param({"id": "t", "uses": "X", "with": {"$expand": [{"v": 1}]}}, id="with-key"),
        pytest.param({"id": "t", "run": {"$expand": [{"v": 1}], "v": {"$": "expand"}}}, id="run-key"),
        pytest.param({"id": "t", "uses": "X", "with": {"v": {"$expand": [1, 2]}}}, id="value"),
        pytest.param({"id": "t", "run": {"v": {"$": "expand"}}}, id="placeholder"),
    ],
)
def test_2027_02_28_rejects_task_mapping_in_older_versions(task):
    with pytest.raises(
        ValidationError,
        match=r"tasks\.1\.task\n.*task mapping \(\$expand\) needs \$schema version 2027-02-28",
    ):
        _migrate_from_2026_10_30(tasks=[{"id": "a"}, task])


@pytest.mark.parametrize("marker", ["$f", "$file", "$t"])
def test_2027_02_28_rejects_dag_doc_md_marker_in_older_versions(marker):
    with pytest.raises(
        ValidationError, match=re.escape(f"marker key {marker!r} may only be used in 'with:'")
    ):
        _migrate_from_2026_10_30(tasks=[], doc_md={marker: "notes.md"})


@pytest.mark.parametrize(
    ("body", "message"),
    [
        pytest.param({"tasks": [{"group": "g", "tasks": [{"id": "a"}]}]}, "task groups need", id="group"),
        pytest.param({"tasks": [{"id": "a", "run": {"n": {"$arg": "n"}}}]}, r"\$arg needs", id="arg"),
        pytest.param(
            {
                "templates": {"tpl": {"tasks": [{"group": "g", "tasks": [{"id": "b"}]}]}},
                "tasks": [{"id": "a"}],
            },
            "task groups need",
            id="group-in-template",
        ),
    ],
)
def test_2027_02_28_rejects_task_groups_in_older_versions(body, message):
    with pytest.raises(ValidationError, match=rf"{message} \$schema version 2027-02-28 or later"):
        _migrate_from_2026_10_30(**body)


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({"tasks": [{"id": "a", "run": {"group": "admins"}}]}, id="run"),
        pytest.param({"tasks": [{"id": "a", "with": {"body": {"spec": {"group": "x"}}}}]}, id="nested"),
        pytest.param({"tasks": [{"id": "a", "with": {"group": "admins"}}]}, id="with"),
        pytest.param(
            {"templates": {"tpl": {"with": {"group": "admins"}}}, "tasks": [{"id": "a", "extends": ["tpl"]}]},
            id="template",
        ),
    ],
)
def test_2027_02_28_accepts_group_argument_in_older_versions(body):
    _migrate_from_2026_10_30(**body)


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({"tasks": [{"id": "a", "uses": "m:A.B"}]}, id="task"),
        pytest.param(
            {"templates": {"tpl": {"uses": "m:A.B"}}, "tasks": [{"id": "a", "extends": ["tpl"]}]},
            id="template",
        ),
        pytest.param({"tasks": [], "schedule": {"uses": "m:A.B"}}, id="timetable"),
    ],
)
def test_2027_02_28_rejects_nested_import_path_in_older_versions(body):
    with pytest.raises(ValidationError, match=r"'module:attr' import path needs \$schema version 2027-02-28"):
        _migrate_from_2026_10_30(**body)


def test_2027_02_28_accepts_colon_elsewhere_in_older_versions():
    _migrate_from_2026_10_30(
        schedule="0 3 * * *", tasks=[{"id": "a", "uses": "m.A", "with": {"uses": "m:A"}}]
    )


def test_2027_02_28_rejects_dotted_task_id_after_migration():
    with pytest.raises(ValidationError, match="may not start with a dot"):
        _migrate_from_2026_10_30(tasks=[{"id": ".a"}])


def test_2027_02_28_reports_head_failure_after_migration_as_validation_error():
    with pytest.raises(ValidationError, match=r"references unknown task or group 'a'"):
        _migrate_from_2026_10_30(tasks=[{"id": "t", "with": {"v": {"$x": {"task": "a", "key": "k"}}}}])


def test_2027_02_28_migrates_without_serializer_warnings(recwarn):
    values = {
        "x": {"$x": {"task": "a", "key": "k"}},
        "t": {"$t": "{{ ds }}"},
        "f": {"$f": "path.sql"},
        "c": {"$const": {"$x": "a"}},
        "l": [1, {"n": {"$x": {"task": "a"}}}],
    }
    _migrate_from_2026_10_30(tasks=[{"id": "a"}, {"id": "t", "with": values}])
    assert not recwarn.list


def test_2027_02_28_flattens_keyed_xcom_in_templates():
    out = _migrate_from_2026_10_30(
        templates={"base": {"with": {"v": {"$x": {"task": "a", "key": "k"}}}, "retries": 2}},
        tasks=[{"id": "a"}],
    )
    assert out["templates"] == {"base": {"with": {"v": {"$x": "a", "key": "k"}}, "retries": 2}}


def test_2027_02_28_flattens_keyed_xcom_in_extended_templates():
    out = _migrate_from_2026_10_30(
        templates={"base": {"with": {"v": {"$x": {"task": "a", "key": "k"}}}, "retries": 2}},
        tasks=[{"id": "a"}, {"id": "t", "extends": "base", "with": {"w": 1}}],
    )
    (_, task) = out["tasks"]
    assert task["with"] == {"v": {"$x": "a", "key": "k"}, "w": 1}
    assert task["retries"] == 2


def test_2027_02_28_leaves_other_task_keys_alone():
    task = {"id": "t", "doc_md": {"$x": {"task": "a", "key": "k"}}, "with": {}}
    out = _migrate_from_2026_10_30(tasks=[{"id": "a"}, task])
    assert out["tasks"] == [{"id": "a"}, task]


def test_2027_02_28_does_not_mutate_shared_nodes():
    ref = {"$x": {"task": "a", "key": "k"}}
    out = _migrate_from_2026_10_30(tasks=[{"id": "a"}, {"id": "t", "with": {"v": ref}, "doc_md": ref}])
    (_, task) = out["tasks"]
    assert task["with"] == {"v": {"$x": "a", "key": "k"}}
    assert task["doc_md"] == {"$x": {"task": "a", "key": "k"}}
    assert ref == {"$x": {"task": "a", "key": "k"}}


class _AppendV2(VersionChange):
    "test-only: appends a marker so a run is observable and non-idempotent."

    description = __doc__
    instructions_to_migrate_to_previous_version = ()

    @convert_request_to_next_version_for(DagDocument)  # type: ignore[arg-type]
    def _move(request):
        request.body["trail"] = request.body.get("trail", "") + "+v2"


class _AppendV3(VersionChange):
    "test-only: appends a marker so a run is observable and non-idempotent."

    description = __doc__
    instructions_to_migrate_to_previous_version = ()

    @convert_request_to_next_version_for(DagDocument)  # type: ignore[arg-type]
    def _move(request):
        request.body["trail"] = request.body.get("trail", "") + "+v3"


_THREE_VERSIONS = VersionBundle(
    HeadVersion(),
    Version("2027-06-01", _AppendV3),
    Version("2027-01-01", _AppendV2),
    Version("2026-10-30"),
)


def test_migration_from_middle_version_skips_its_own_converter():
    # Pinning the middle version applies only the newer converter; the pinned
    # version's own converter is skipped.
    m = migrator.DagDocumentMigrator(_THREE_VERSIONS)
    body = {"$schema": migrator.schema_from_version("2027-01-01"), "dag_id": "d", "tasks": []}
    out = m.resolve_and_migrate(body)
    assert out.model_extra["trail"] == "+v3"
    assert "trail" not in body  # the input body is not mutated


def test_migration_from_oldest_runs_every_newer_converter():
    m = migrator.DagDocumentMigrator(_THREE_VERSIONS)
    out = m.resolve_and_migrate(
        {"$schema": migrator.schema_from_version("2026-10-30"), "dag_id": "d", "tasks": []}
    )
    assert out.model_extra["trail"] == "+v2+v3"  # oldest -> both converters, oldest-to-newest


@pytest.mark.parametrize("marker", ["$envsub", "$const"])
@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda m: {"dag_id": m}, id="dag-id"),
        pytest.param(lambda m: {"schedule": m}, id="schedule"),
        pytest.param(lambda m: {"schedule": {"uses": m}}, id="timetable-uses"),
        pytest.param(lambda m: {"tasks": [{"id": m}]}, id="task-id"),
        pytest.param(lambda m: {"tasks": [{"id": "t", "uses": m}]}, id="uses"),
        pytest.param(lambda m: {"tasks": [{"id": "t", "needs": [m]}]}, id="needs"),
        pytest.param(lambda m: {"tasks": [{"id": "t", "extends": m}]}, id="extends"),
        pytest.param(lambda m: {"templates": {"tp": {"extends": [m]}}}, id="template-extends"),
    ],
)
def test_2027_02_28_rejects_document_string_markers_in_older_versions(build, marker):
    with pytest.raises(ValidationError, match=rf"\{marker} .*needs \$schema version 2027-02-28 or later"):
        _migrate_from_2026_10_30(**{"tasks": [], **build({marker: "${NO:-x}"})})


@pytest.mark.parametrize("field", ["with", "run"])
@pytest.mark.parametrize("holder", ["tasks", "templates"])
def test_2027_02_28_rejects_envsub_argument_in_older_versions(holder, field):
    task = {"id": "t", field: {"a": [{"b": {"$envsub": "${NO:-x}"}}]}}
    with pytest.raises(ValidationError, match=r"\$envsub needs \$schema version 2027-02-28 or later"):
        _migrate_from_2026_10_30(**{holder: [task] if holder == "tasks" else {"tp": task}})


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param({"params": {"p": [{"$const": 1}]}}, id="dag"),
        pytest.param({"tasks": [{"id": "t", "doc_md": {"$const": "x"}}]}, id="task"),
    ],
)
def test_2027_02_28_rejects_const_in_untyped_keys_in_older_versions(extra):
    with pytest.raises(ValidationError, match=r"\$const in .* needs \$schema version 2027-02-28 or later"):
        _migrate_from_2026_10_30(**extra)


def test_2027_02_28_keeps_envsub_mappings_literal():
    literal = {"$envsub": "${NO}", "x": {"$envsub": 1}}
    kept = {"$const": literal}
    out = _migrate_from_2026_10_30(
        params={"p": [literal], "q": 1},
        schedule={"uses": "T", "with": {"a": literal, "b": [{"$const": 1}], "c": 2}},
        templates={"tp": {"executor_config": literal}},
        tasks=[{"id": "t", "extends": "tp", "params": {"p": literal}, "with": {"a": {"$const": literal}}}],
    )
    assert out["params"] == {"p": [kept], "q": 1}
    assert out["schedule"] == {"uses": "T", "with": {"a": kept, "b": [{"$const": {"$const": 1}}], "c": 2}}
    assert out["templates"] == {"tp": {"executor_config": kept}}
    assert out["tasks"] == [
        {"id": "t", "executor_config": kept, "params": {"p": kept}, "with": {"a": {"$const": literal}}}
    ]
    assert literal == {"$envsub": "${NO}", "x": {"$envsub": 1}}

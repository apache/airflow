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

import copy
import datetime
import functools
import gc
import inspect
import sys
import textwrap
import weakref
import zipfile
from collections.abc import Mapping
from types import SimpleNamespace
from typing import Any, NamedTuple
from unittest import mock

import pendulum
import pytest
from dateutil.relativedelta import relativedelta

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset, BaseOperator, Context, DeadlineReference, TaskGroup, XComArg, task_group
from airflow.sdk.bases.notifier import BaseNotifier
from airflow.sdk.definitions._internal.expandinput import (
    DictOfListsExpandInput,
    ListOfDictsExpandInput,
    MappedArgument,
)
from airflow.sdk.definitions._internal.templater import LiteralValue
from airflow.sdk.definitions._internal.types import NOTSET
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.sdk.definitions.taskgroup import MappedTaskGroup
from airflow.sdk.definitions.timetables.simple import OnceTimetable
from airflow.sdk.definitions.xcom_arg import ConcatXComArg, LiteralKeysXComArg, PlainXComArg, ZipXComArg
from airflow.sdk.importers import ZipMemberDagDefinition
from airflow.sdk.importers.base import FilesystemDagDefinition
from airflow.sdk.importers.yaml_importer.importer import YamlDagImporter
from airflow.serialization.serialized_objects import TaskGroupSerialization
from airflow.serialization.stub_arg_bindings import build_arg_bindings

HEAD_SCHEMA = "https://airflow.apache.org/schemas/dag/2027-02-28.json"


class _RecordingOperator(BaseOperator):
    """A trivial operator with one templated field (``payload``) and one plain field (``note``)."""

    template_fields = ("payload",)
    template_ext = (".sql",)  # non-empty so the importer emptying it to () is observable, not vacuous

    def __init__(self, *, payload=None, note=None, **kwargs):
        super().__init__(**kwargs)
        self.payload = payload
        self.note = note

    def execute(self, context):
        return self.payload


OP = f"{__name__}.{_RecordingOperator.__name__}"


class _DefaultTemplateOperator(BaseOperator):
    """Templates ``preset`` by default (set in __init__, not by the author) plus author-set ``payload``."""

    template_fields = ("payload", "preset")

    def __init__(self, *, payload=None, preset="{{ ds }}", **kwargs):
        super().__init__(**kwargs)
        self.payload = payload
        self.preset = preset

    def execute(self, context):
        return self.payload


OP_DEFAULT_TEMPLATE = f"{__name__}.{_DefaultTemplateOperator.__name__}"


class _TemporalOperator(BaseOperator):
    """An operator with a datetime-typed argument (``cutoff``)."""

    def __init__(self, *, cutoff: datetime.datetime | None = None, **kwargs):
        super().__init__(**kwargs)
        self.cutoff = cutoff


OP_TEMPORAL = f"{__name__}.{_TemporalOperator.__name__}"


class _DateOperator(BaseOperator):
    """An operator with a date-typed argument (``day``)."""

    def __init__(self, *, day: datetime.date | None = None, **kwargs):
        super().__init__(**kwargs)
        self.day = day


OP_DATE = f"{__name__}.{_DateOperator.__name__}"


class _PendulumOperator(BaseOperator):
    """An operator with pendulum-typed temporal arguments."""

    def __init__(self, *, when: pendulum.DateTime | None = None, day: pendulum.Date | None = None, **kwargs):
        super().__init__(**kwargs)
        self.when = when
        self.day = day


OP_PENDULUM = f"{__name__}.{_PendulumOperator.__name__}"


class _PeriodOperator(BaseOperator):
    """An operator with time-period-typed arguments."""

    def __init__(
        self,
        *,
        gap: datetime.timedelta | None = None,
        window: relativedelta | None = None,
        either: datetime.timedelta | relativedelta | None = None,
        span: pendulum.Duration | None = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.gap = gap
        self.window = window
        self.either = either
        self.span = span


OP_PERIOD = f"{__name__}.{_PeriodOperator.__name__}"


@pytest.fixture
def mock_bundle(tmp_path):
    bundle_dir = tmp_path / "bundle"
    bundle_dir.mkdir(parents=True, exist_ok=True)
    return SimpleNamespace(name="test_bundle", path=bundle_dir)


def _def(bundle, name: str, body: str) -> FilesystemDagDefinition:
    path = bundle.path / name
    path.write_text(textwrap.dedent(body))
    return FilesystemDagDefinition(path=path)


def _doc(tasks: str, *, dag_id: str = "d", extra: str = "", schema: str = HEAD_SCHEMA) -> str:
    return (
        f"$schema: {schema}\ndag_id: {dag_id}\n{extra}tasks:\n{textwrap.indent(textwrap.dedent(tasks), '  ')}"
    )


def test_can_handle():
    importer = YamlDagImporter()
    assert importer.can_handle("dag.yaml")
    assert importer.can_handle("dag.yml")
    assert not importer.can_handle("dag.py")
    assert not importer.can_handle("dag.json")


def test_get_source_code(mock_bundle):
    definition = _def(mock_bundle, "d.yaml", f"$schema: {HEAD_SCHEMA}\ndag_id: d\ntasks: []\n")
    src = YamlDagImporter().get_source_code(definition)
    assert src.language == "yaml"
    assert "$schema" in src.source_code


_DRAFT_SCHEMA = "https://json-schema.org/draft/2020-12/schema"


@pytest.mark.parametrize(
    ("case", "body", "expected"),
    [
        # Recognized: $schema declares the canonical Dag URL, in any of its spellings.
        ("yaml", f"$schema: {HEAD_SCHEMA}\ndag_id: d\ntasks: []\n", True),
        ("yaml_quoted_value", f'$schema: "{HEAD_SCHEMA}"\n', True),
        ("yaml_quoted_key", f'"$schema": {HEAD_SCHEMA}\n', True),
        ("yaml_space_before_colon", f"$schema : {HEAD_SCHEMA}\n", True),
        ("yaml_not_first_line", f"dag_id: d\n$schema: {HEAD_SCHEMA}\n", True),
        ("json", f'{{"$schema": "{HEAD_SCHEMA}", "dag_id": "d", "tasks": []}}', True),
        # Skipped: no $schema declaration naming the canonical Dag URL.
        ("no_schema", "just: config\n", False),
        ("other_schema_url", f"$schema: {_DRAFT_SCHEMA}\n", False),
        ("url_only_no_schema", f"note: see {HEAD_SCHEMA}\n", False),
        # The URL sits in another field while $schema is something else -- the published snapshot's shape.
        ("url_in_other_field", f"$schema: {_DRAFT_SCHEMA}\n$id: {HEAD_SCHEMA}\n", False),
        # The word "$schema" appears in prose, not as a declaration whose value is the URL.
        ("schema_word_in_prose", f"description: set $schema at {HEAD_SCHEMA}\n", False),
        # A different key that merely starts with "$schema".
        ("different_schema_key", f"$schema_version: {HEAD_SCHEMA}\n", False),
    ],
)
def test_might_contain_dag_sniff(mock_bundle, case, body, expected):
    importer = YamlDagImporter()
    definition = _def(mock_bundle, f"{case}.yaml", body)
    assert importer.might_contain_dag(definition, safe_mode=True) is expected


def test_might_contain_dag_skips_sniff_without_safe_mode(mock_bundle):
    # Without safe mode the sniff is bypassed and every file is kept; the parser reports non-Dags.
    importer = YamlDagImporter()
    definition = _def(mock_bundle, "config.yaml", "just: config\n")
    assert importer.might_contain_dag(definition, safe_mode=False)


def test_might_contain_dag_keeps_unreadable_file(mock_bundle):
    # A file that cannot be read is kept rather than silently dropped.
    importer = YamlDagImporter()
    definition = _def(mock_bundle, "gone.yaml", f"$schema: {HEAD_SCHEMA}\n")
    definition.path.unlink()
    assert importer.might_contain_dag(definition, safe_mode=True)


def test_list_dag_definitions_skips_non_dag_yaml(mock_bundle):
    _def(mock_bundle, "dag.yaml", f"$schema: {HEAD_SCHEMA}\ndag_id: d\ntasks: []\n")
    _def(mock_bundle, "config.yaml", "just: config\n")  # no $schema -> skipped
    _def(mock_bundle, "notes.txt", "hello")  # wrong extension
    names = {d.path.name for d in YamlDagImporter().list_dag_definitions(mock_bundle)}
    assert names == {"dag.yaml"}


def test_import_builds_operator_dag(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(
            f"""
            - {{id: a, uses: {OP}, with: {{payload: hi}}}}
            - {{id: b, uses: {OP}, with: {{payload: {{$x: a}}}}}}
            """,
            dag_id="pipeline",
            extra="catchup: false\n",
        ),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    (dag,) = result.dags
    assert dag.dag_id == "pipeline"
    assert set(dag.task_ids) == {"a", "b"}
    assert dag.catchup is False  # Dag-level attribute passed through
    assert dag.bundle_name == "test_bundle"
    a, b = dag.get_task("a"), dag.get_task("b")
    assert a.payload == "hi"  # literal
    assert isinstance(b.payload, XComArg)  # $x -> XComArg
    assert b.upstream_task_ids == {"a"}  # XCom wired the dependency
    assert "payload" in b.template_fields  # $x opted the field into rendering
    assert "payload" not in a.template_fields  # a's unmarked literal was dropped from rendering


def test_import_wires_needs(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: a, uses: {OP}, with: {{payload: x}}}}
            - {{id: b, uses: {OP}, with: {{payload: y}}, needs: [a]}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].get_task("b").upstream_task_ids == {"a"}


def test_import_bodyless_task_becomes_empty_operator(mock_bundle):
    definition = _def(mock_bundle, "dag.yaml", _doc("- {id: a}"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert type(result.dags[0].get_task("a")).__name__ == "EmptyOperator"


def test_import_bodyless_task_with_args_errors(mock_bundle):
    definition = _def(mock_bundle, "dag.yaml", _doc("- {id: a, with: {x: 1}}"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any(
        "Invalid arguments were passed to EmptyOperator" in e.message and "'x'" in e.message
        for e in result.errors
    )


def test_import_schedule_cron(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP}, with: {{payload: x}}}}", extra="schedule: '0 3 * * *'\n"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].schedule == "0 3 * * *"


def test_import_schedule_timetable(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(
            f"- {{id: a, uses: {OP}, with: {{payload: x}}}}",
            extra="schedule: {uses: airflow.sdk.definitions.timetables.simple.OnceTimetable}\n",
        ),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert isinstance(result.dags[0].timetable, OnceTimetable)


def test_import_keyed_xcom_on_uses_task(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: a, uses: {OP}, with: {{payload: x}}}}
            - {{id: b, uses: {OP}, with: {{payload: {{$x: a, key: out}}}}}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    b = result.dags[0].get_task("b")
    assert isinstance(b.payload, XComArg)
    assert b.payload.key == "out"
    assert b.upstream_task_ids == {"a"}


@pytest.mark.parametrize(
    ("value", "hour"),
    [("2024-01-01", 0), ("'2024-01-01'", 0), ("2024-01-01T03:30:00", 3)],  # YAML date, ISO string, datetime
)
def test_import_coerces_temporal_start_date(mock_bundle, value, hour):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP}, with: {{payload: x}}}}", extra=f"start_date: {value}\n"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    start = result.dags[0].start_date
    assert isinstance(start, datetime.datetime)  # promoted from date/string
    assert start.tzinfo is not None  # localized by DAG()
    assert (start.year, start.month, start.day, start.hour) == (2024, 1, 1, hour)


def test_import_does_not_coerce_nontemporal_arg(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP}, owner: '2024-01-01', with: {{payload: x}}}}"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].get_task("a").owner == "2024-01-01"


def test_import_coerces_temporal_with_arg(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP_TEMPORAL}, with: {{cutoff: 2024-01-01}}}}"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    cutoff = result.dags[0].get_task("a").cutoff
    assert isinstance(cutoff, datetime.datetime)
    assert (cutoff.year, cutoff.month, cutoff.day) == (2024, 1, 1)


@pytest.mark.parametrize(
    ("value", "exp_type"),
    [
        ("2024-01-01", datetime.date),  # YAML date -> plain date
        ("'2024-01-01'", datetime.date),  # ISO date string -> plain date
        ("2024-01-01T03:30:00", datetime.datetime),  # a datetime is a date subtype, left as-is
    ],
)
def test_import_coerces_date_with_arg(mock_bundle, value, exp_type):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP_DATE}, with: {{day: {value}}}}}"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    day = result.dags[0].get_task("a").day
    assert type(day) is exp_type
    assert (day.year, day.month, day.day) == (2024, 1, 1)


def test_import_coerces_pendulum_temporal_args(mock_bundle):
    # a pendulum.DateTime / pendulum.Date annotation yields pendulum values, not stdlib
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP_PENDULUM}, with: {{when: 2024-01-01T03:30:00, day: 2024-01-01}}}}"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    task = result.dags[0].get_task("a")
    assert type(task.when) is pendulum.DateTime
    assert (task.when.year, task.when.month, task.when.day, task.when.hour) == (2024, 1, 1, 3)
    assert type(task.day) is pendulum.Date
    assert (task.day.year, task.day.month, task.day.day) == (2024, 1, 1)


def test_import_coerces_timedelta_with_arg(mock_bundle):
    # a timedelta-typed argument accepts the short form and ISO-8601
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: a, uses: {OP_PERIOD}, with: {{gap: 1h30m}}}}
            - {{id: b, uses: {OP_PERIOD}, with: {{gap: PT90M}}}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].get_task("a").gap == datetime.timedelta(hours=1, minutes=30)
    assert result.dags[0].get_task("b").gap == datetime.timedelta(minutes=90)


def test_import_coerces_relativedelta_with_arg(mock_bundle):
    definition = _def(
        mock_bundle, "dag.yaml", _doc(f"- {{id: a, uses: {OP_PERIOD}, with: {{window: P1Y2M}}}}")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].get_task("a").window == relativedelta(years=1, months=2)


def test_import_coerces_pendulum_duration_with_arg(mock_bundle):
    # a pendulum.Duration arg accepts the short form and an ISO duration carrying
    # years/months (which a timedelta cannot represent)
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(
            f"- {{id: a, uses: {OP_PERIOD}, with: {{span: 5m}}}}\n"
            f"- {{id: b, uses: {OP_PERIOD}, with: {{span: P1Y2M}}}}",
        ),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    span_a = result.dags[0].get_task("a").span
    span_b = result.dags[0].get_task("b").span
    assert type(span_a) is pendulum.Duration
    assert span_a == pendulum.Duration(minutes=5)
    assert type(span_b) is pendulum.Duration
    assert (span_b.years, span_b.months) == (1, 2)


def test_import_period_union_picks_type_by_components(mock_bundle):
    # for an arg that accepts both, an ISO duration with months/years becomes a relativedelta,
    # otherwise a timedelta
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: a, uses: {OP_PERIOD}, with: {{either: P1D}}}}
            - {{id: b, uses: {OP_PERIOD}, with: {{either: P1M}}}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].get_task("a").either == datetime.timedelta(days=1)
    assert result.dags[0].get_task("b").either == relativedelta(months=1)


def test_import_does_not_coerce_unparseable_duration(mock_bundle):
    # months need a relativedelta, so P1M on a timedelta-only arg is left as-is; the short form is
    # timedelta-only, so it is left as-is on a relativedelta arg
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: a, uses: {OP_PERIOD}, with: {{gap: P1M}}}}
            - {{id: b, uses: {OP_PERIOD}, with: {{window: 5m}}}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].get_task("a").gap == "P1M"
    assert result.dags[0].get_task("b").window == "5m"


def test_import_coerces_task_level_timedelta(mock_bundle):
    definition = _def(
        mock_bundle, "dag.yaml", _doc(f"- {{id: a, uses: {OP}, with: {{payload: x}}, retry_delay: PT5M}}")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].get_task("a").retry_delay == datetime.timedelta(minutes=5)


def test_import_coerces_dag_level_timedelta(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP}, with: {{payload: x}}}}", extra="dagrun_timeout: 5m\n"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].dagrun_timeout == datetime.timedelta(minutes=5)


def test_import_schedule_timetable_coerces_delta(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(
            f"- {{id: a, uses: {OP}, with: {{payload: x}}}}",
            extra=(
                "schedule: {uses: airflow.sdk.definitions.timetables.interval."
                "DeltaDataIntervalTimetable, with: {delta: P1D}}\n"
            ),
        ),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].timetable.delta == datetime.timedelta(days=1)


def test_import_code_task_builds_stub_operator(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: a, uses: {OP}, with: {{payload: hi}}}}
            - {{id: b, run: {{value: {{$x: a}}, label: done}}, queue: handlers}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    b = result.dags[0].get_task("b")
    assert type(b).__name__ == "_StubOperator"
    assert getattr(b, "is_stub", False) is True  # the real stub operator Airflow serializes
    assert b.queue == "handlers"  # task-level attribute passed through
    assert isinstance(b.op_kwargs["value"], XComArg)  # $x -> XComArg, bound as a handler argument
    assert b.op_kwargs["label"] == "done"  # literal bound verbatim (run args are never rendered)
    assert b.upstream_task_ids == {"a"}  # $x wired the dependency
    # The stub is fed a callable whose ordered parameters are the run argument names, so core
    # serialization can build the handler arg-binding spec (AIP-108) from a real signature.
    assert list(inspect.signature(b.python_callable).parameters) == ["value", "label"]
    assert all(
        p.kind is inspect.Parameter.KEYWORD_ONLY
        for p in inspect.signature(b.python_callable).parameters.values()
    )


def test_import_mixed_container_keeps_literal_siblings_literal(mock_bundle):
    (mock_bundle.path / "note.txt").write_text("hello")
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: up, uses: {OP}, with: {{payload: x}}}}
            - {{id: t, uses: {OP}, with: {{payload: {{a: {{$x: up}}, b: '{{{{ not a template }}}}', c: {{$const: 7}}, d: {{$f: note.txt}}}}}}}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    payload = result.dags[0].get_task("t").payload
    assert isinstance(payload["a"], XComArg)  # $x still resolves
    # the container renders ($x present), so every literal sibling -- plain, $const, $f -- stays wrapped
    assert isinstance(payload["b"], LiteralValue)
    assert payload["b"].value == "{{ not a template }}"
    assert isinstance(payload["c"], LiteralValue)
    assert payload["c"].value == 7
    assert isinstance(payload["d"], LiteralValue)
    assert payload["d"].value == "hello"


def test_import_code_task_rejects_non_identifier_arg(mock_bundle):
    definition = _def(mock_bundle, "dag.yaml", _doc("- {id: a, run: {'bad-name': 1}}"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("not a valid identifier" in e.message for e in result.errors)


def test_import_run_task_rejects_with(mock_bundle):
    definition = _def(mock_bundle, "dag.yaml", _doc("- {id: t, run: {n: 1}, with: {region: eu}}"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("takes its inputs under 'run:'" in e.message for e in result.errors)


def test_import_run_rejects_non_json_literal(mock_bundle):
    definition = _def(mock_bundle, "dag.yaml", _doc("- {id: t, run: {day: 2024-01-01}}"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("must be JSON-serializable" in e.message for e in result.errors)


def test_import_run_rejects_context_key_arg(mock_bundle):
    definition = _def(mock_bundle, "dag.yaml", _doc("- {id: t, run: {ds: 1}}"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("cannot be named" in e.message for e in result.errors)


def test_import_rejects_marker_key_in_extras(mock_bundle):
    # Dag-level extras bypass the value grammar; a marker nested there is a typo, not a literal dict.
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP}, with: {{payload: x}}}}", extra="params: {p: {$f: README.md}}\n"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("marker key '$f'" in e.message for e in result.errors)


@pytest.mark.parametrize("marker", ["{$x: a}", "{$t: 'v'}", "{$f: q.sql}"])
def test_import_marker_on_non_template_field_errors(mock_bundle, marker):
    (mock_bundle.path / "q.sql").write_text("SELECT 1")  # exists, so this is not a missing-file error
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: a, uses: {OP}, with: {{payload: hi}}}}
            - {{id: b, uses: {OP}, with: {{payload: ok, note: {marker}}}}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("only allowed on templated fields" in e.message for e in result.errors)


def test_import_base_operator_arg_in_with_errors(mock_bundle):
    definition = _def(
        mock_bundle, "dag.yaml", _doc(f"- {{id: a, uses: {OP}, with: {{payload: x, retries: 2}}}}")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("'retries'" in e.message and "not under 'with'" in e.message for e in result.errors)


@pytest.mark.parametrize(
    "body", ["- {{id: a, uses: {op}, with: {{payload: x}}, note: 1}}", "- {{id: a, run: {{}}, note: 1}}"]
)
def test_import_operator_arg_at_task_level_errors(mock_bundle, body):
    definition = _def(mock_bundle, "dag.yaml", _doc(body.format(op=OP)))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("not task-level" in e.message and "'note'" in e.message for e in result.errors)


def test_import_literal_by_default(mock_bundle):
    definition = _def(
        mock_bundle, "dag.yaml", _doc(f"- {{id: a, uses: {OP}, with: {{payload: '{{{{ ds }}}}'}}}}")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    a = result.dags[0].get_task("a")
    assert a.payload == "{{ ds }}"  # kept literal
    assert tuple(a.template_fields) == ()  # not rendered
    assert tuple(a.template_ext) == ()


def test_import_template_marker_sets_template_fields(mock_bundle):
    definition = _def(
        mock_bundle, "dag.yaml", _doc(f"- {{id: a, uses: {OP}, with: {{payload: {{$t: '{{{{ ds }}}}'}}}}}}")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    a = result.dags[0].get_task("a")
    assert a.payload == "{{ ds }}"
    assert set(a.template_fields) == {"payload"}  # $t opts the field into rendering


def test_import_keeps_operator_default_template_fields(mock_bundle):
    definition = _def(
        mock_bundle, "dag.yaml", _doc(f"- {{id: a, uses: {OP_DEFAULT_TEMPLATE}, with: {{payload: hi}}}}")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    a = result.dags[0].get_task("a")
    assert set(a.template_fields) == {"preset"}  # operator default kept; author's unmarked payload dropped
    assert a.payload == "hi"  # author-set unmarked field no longer renders


def test_import_file_ref_reads_verbatim(mock_bundle):
    (mock_bundle.path / "query.sql").write_text("SELECT 1")
    definition = _def(
        mock_bundle, "dag.yaml", _doc(f"- {{id: a, uses: {OP}, with: {{payload: {{$f: query.sql}}}}}}")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    a = result.dags[0].get_task("a")
    assert a.payload == "SELECT 1"  # file contents, read at build time
    assert tuple(a.template_fields) == ()  # $f is verbatim, not a template


@pytest.mark.parametrize(
    "schema",
    [
        pytest.param("https://airflow.apache.org/schemas/dag/2026-10-30.json", id="2026-10-30"),
        pytest.param(HEAD_SCHEMA, id="2027-02-28"),
    ],
)
def test_import_dag_doc_md_string_is_literal(mock_bundle, monkeypatch, schema):
    (mock_bundle.path / "notes.md").write_text("from the file")
    monkeypatch.chdir(mock_bundle.path)  # DAG's own converter would read notes.md from here
    definition = _def(mock_bundle, "dag.yaml", _doc("- {id: a}", extra="doc_md: notes.md\n", schema=schema))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].doc_md == "notes.md"


@pytest.mark.parametrize("marker", ["$f", "$file"])
def test_import_dag_doc_md_file_ref_reads_next_to_document(mock_bundle, marker):
    (mock_bundle.path / "docs").mkdir()
    (mock_bundle.path / "docs" / "notes.md").write_text("# Notes")
    definition = _def(
        mock_bundle, "dag.yaml", _doc("- {id: a}", extra=f"doc_md: {{{marker}: docs/notes.md}}\n")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].doc_md == "# Notes"


@pytest.mark.parametrize("marker", ["{$t: x}", "{$x: a}"])
def test_import_dag_doc_md_rejects_other_marker(mock_bundle, marker):
    definition = _def(mock_bundle, "dag.yaml", _doc("- {id: a}", extra=f"doc_md: {marker}\nschedule: 5\n"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    messages = [e.message for e in result.errors]
    assert any("doc_md takes a string, $f, $envsub or $const, not" in m for m in messages)
    assert any("schedule" in m for m in messages), messages


@pytest.mark.parametrize("bad_path", ["../../etc/passwd", "/etc/passwd"])
def test_import_file_ref_outside_dag_dir_is_rejected(mock_bundle, bad_path):
    definition = _def(
        mock_bundle, "dag.yaml", _doc(f"- {{id: a, uses: {OP}, with: {{payload: {{$f: '{bad_path}'}}}}}}")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("resolves outside" in e.message for e in result.errors)


_ZIP_OP_SOURCE = """
from airflow.sdk import BaseOperator


class ZipOp(BaseOperator):
    template_fields = ("payload",)

    def __init__(self, *, payload=None, **kwargs):
        super().__init__(**kwargs)
        self.payload = payload

    def execute(self, context):
        return self.payload
"""


def test_import_yaml_inside_zip_bundle(tmp_path):
    zip_path = tmp_path / "bundle.zip"
    with zipfile.ZipFile(zip_path, "w") as z:
        z.writestr("_ziptest_ops.py", _ZIP_OP_SOURCE)
        z.writestr("q.sql", "SELECT 42")
        z.writestr(
            "dag.yaml",
            _doc("- {id: a, uses: _ziptest_ops.ZipOp, with: {payload: {$f: q.sql}}}", dag_id="z"),
        )
    definition = ZipMemberDagDefinition(zip_path=zip_path, file_path="dag.yaml")
    bundle = SimpleNamespace(name="zbundle", path=tmp_path)
    result = YamlDagImporter().import_definition(definition, bundle=bundle)
    assert result.success, result.errors
    a = result.dags[0].get_task("a")
    assert type(a).__name__ == "ZipOp"  # imported from a module inside the zip (import_context)
    assert a.payload == "SELECT 42"  # $f read a sibling member in the same archive


def test_import_template_file_reads_then_templates(mock_bundle):
    (mock_bundle.path / "query.sql").write_text("SELECT {{ ds }}")
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP}, with: {{payload: {{$t: {{$f: query.sql}}}}}}}}"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    a = result.dags[0].get_task("a")
    assert a.payload == "SELECT {{ ds }}"  # file contents, to be rendered at run time
    assert set(a.template_fields) == {"payload"}  # $t over $f is a template file


def test_import_templated_filename_is_reserved(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"- {{id: a, uses: {OP}, with: {{payload: {{$f: {{$t: '{{{{ ds }}}}.sql'}}}}}}}}"),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert result.errors
    assert result.errors[0].error_type == "parse"


def test_import_parse_error(mock_bundle):
    definition = _def(mock_bundle, "dag.yaml", "dag_id: d\ntasks: []\n")  # missing $schema
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert result.errors
    assert result.errors[0].error_type == "parse"


def test_import_unknown_operator_errors(mock_bundle):
    definition = _def(mock_bundle, "dag.yaml", _doc("- {id: a, uses: does.not.Exist, with: {}}"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("No module named" in e.message for e in result.errors)


def test_import_one_bad_document_fails_whole_file(mock_bundle):
    good = _doc(f"- {{id: a, uses: {OP}, with: {{payload: x}}}}", dag_id="good")
    bad = _doc("- {id: a, uses: does.not.Exist, with: {}}", dag_id="bad")
    definition = _def(mock_bundle, "dag.yaml", f"{good}\n---\n{bad}")
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert len(result.errors) == 1
    err = result.errors[0]
    assert "dag_id=" not in err.source_reference  # keyed by the file, not the document
    assert "dag_id='bad'" in err.message  # the failing document is named, not mashed


def test_import_duplicate_dag_id_across_documents_errors(mock_bundle):
    one = _doc(f"- {{id: a, uses: {OP}, with: {{payload: x}}}}", dag_id="dup")
    two = _doc(f"- {{id: b, uses: {OP}, with: {{payload: y}}}}", dag_id="dup")
    definition = _def(mock_bundle, "dag.yaml", f"{one}\n---\n{two}")
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("duplicate dag_id 'dup'" in e.message for e in result.errors)


def test_import_dependency_cycle_errors(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: a, uses: {OP}, with: {{payload: x}}, needs: [b]}}
            - {{id: b, uses: {OP}, with: {{payload: y}}, needs: [a]}}
            - {{id: c, uses: {OP}, with: {{payload: z}}, needs: [a]}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    (error,) = [e for e in result.errors if "cycle" in e.message]
    assert "'a'" in error.message
    assert "'b'" in error.message
    assert "'c'" not in error.message


def _import_mapped(mock_bundle, tasks: str) -> MappedOperator:
    """Import *tasks* and return the mapped task ``t``."""
    definition = _def(mock_bundle, "dag.yaml", _doc(tasks))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    task = result.dags[0].get_task("t")
    assert isinstance(task, MappedOperator)
    return task


def test_import_expand_literal_list(mock_bundle):
    t = _import_mapped(
        mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: n, payload: {{$expand: [a, b]}}}}}}"
    )
    assert isinstance(t.expand_input, DictOfListsExpandInput)
    assert t.expand_input.value == {"payload": ["a", "b"]}
    assert t.partial_kwargs["note"] == "n"
    assert "payload" not in t.template_fields  # An expanded value is never rendered.


def test_import_expand_xcom_and_cross_product(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: up, uses: {OP}, with: {{payload: x}}}}
        - {{id: t, uses: {OP}, with: {{payload: {{$expand: {{$x: up}}}}, note: {{$expand: [1, 2]}}}}}}
        """,
    )
    payload = t.expand_input.value["payload"]
    assert isinstance(payload, PlainXComArg)
    assert payload.operator.task_id == "up"
    assert t.expand_input.value["note"] == [1, 2]
    assert t.upstream_task_ids == {"up"}


@pytest.mark.parametrize(
    ("option", "fillvalue"),
    [
        pytest.param("", NOTSET, id="shortest"),
        pytest.param(", default: null", None, id="default-null"),
        pytest.param(", default: 0", 0, id="default"),
    ],
)
def test_import_expand_zip(mock_bundle, option, fillvalue):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: a, uses: {OP}, with: {{payload: x}}}}
        - {{id: b, uses: {OP}, with: {{payload: x}}}}
        - {{id: t, uses: {OP}, with: {{payload: {{$expand: {{$zip: [{{$x: a}}, {{$x: b}}]{option}}}}}}}}}
        """,
    )
    zipped = t.expand_input.value["payload"]
    assert isinstance(zipped, ZipXComArg)
    assert [arg.operator.task_id for arg in zipped.args] == ["a", "b"]
    assert zipped.fillvalue == fillvalue


def test_import_expand_concat_of_zip(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: a, uses: {OP}, with: {{payload: x}}}}
        - {{id: b, uses: {OP}, with: {{payload: x}}}}
        - {{id: t, uses: {OP}, with: {{payload: {{$expand: {{$concat: [{{$x: a}}, {{$zip: [{{$x: a}}, {{$x: b}}]}}]}}}}}}}}
        """,
    )
    concat = t.expand_input.value["payload"]
    assert isinstance(concat, ConcatXComArg)
    assert isinstance(concat.args[0], PlainXComArg)
    assert isinstance(concat.args[1], ZipXComArg)
    assert t.upstream_task_ids == {"a", "b"}


def test_import_expand_coerces_literal_items(mock_bundle):
    t = _import_mapped(
        mock_bundle, f"- {{id: t, uses: {OP_TEMPORAL}, with: {{cutoff: {{$expand: [2024-01-01]}}}}}}"
    )
    (cutoff,) = t.expand_input.value["cutoff"]
    assert isinstance(cutoff, datetime.datetime)


def test_import_expand_keeps_partial_template_and_operator_default(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"- {{id: t, uses: {OP_DEFAULT_TEMPLATE}, with: {{payload: {{$expand: [a, b]}}}}}}",
    )
    assert set(t.template_fields) == {"preset"}  # Operator default kept; the expanded field dropped.
    assert t.template_ext == ()


def test_import_expand_kwargs_xcom_keeps_rows_literal(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: up, uses: {OP}, with: {{payload: x}}}}
        - {{id: t, uses: {OP_DEFAULT_TEMPLATE}, with: {{$expand: {{$x: up}}}}}}
        """,
    )
    assert isinstance(t.expand_input, ListOfDictsExpandInput)
    source = t.expand_input.value
    assert isinstance(source, LiteralKeysXComArg)
    assert source.operator.task_id == "up"
    assert source._litkeys == {"payload", "preset"}  # A row's values for these stay literal when resolved.
    assert set(t.template_fields) == {"payload", "preset"}  # A default a row leaves unset still renders.
    assert t.upstream_task_ids == {"up"}


def test_import_expand_kwargs_concat_keeps_each_part_literal(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: a, uses: {OP}, with: {{payload: x}}}}
        - {{id: b, uses: {OP}, with: {{payload: x}}}}
        - {{id: t, uses: {OP}, with: {{$expand: {{$concat: [{{$x: a}}, {{$x: b}}]}}}}}}
        """,
    )
    concat = t.expand_input.value
    assert isinstance(concat, ConcatXComArg)
    assert all(isinstance(part, LiteralKeysXComArg) and part._litkeys == {"payload"} for part in concat.args)


def test_import_expand_kwargs_xcom_without_template_fields(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: up, uses: {OP_TEMPORAL}}}
        - {{id: t, uses: {OP_TEMPORAL}, with: {{$expand: {{$x: up}}}}}}
        """,
    )
    assert type(t.expand_input.value) is PlainXComArg  # Nothing to keep literal.


def test_import_expand_kwargs_literal_rows(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: up, uses: {OP}, with: {{payload: x}}}}
        - id: t
          uses: {OP}
          with:
            $expand:
              - {{payload: '{{{{ ds }}}}', note: n}}
              - {{payload: {{$x: up}}}}
              - {{payload: {{$t: '{{{{ ds }}}}'}}}}
              - {{$x: up}}
        """,
    )
    plain, xcom_value, template, xcom_row = t.expand_input.value
    assert plain == {"payload": LiteralValue("{{ ds }}"), "note": "n"}  # Literal by default.
    assert type(xcom_value["payload"]) is PlainXComArg  # A value, resolved when the field renders.
    assert template == {"payload": "{{ ds }}"}  # Marked, so it renders.
    assert isinstance(xcom_row, LiteralKeysXComArg)
    assert xcom_row._litkeys == {"payload"}
    assert "payload" in t.template_fields
    assert t.upstream_task_ids == {"up"}


def _resolve(task: MappedOperator, map_index: int) -> tuple[Mapping[str, Any], dict[str, Any]]:
    return task.expand_input.resolve({"ti": SimpleNamespace(map_index=map_index)})


def _render(task: MappedOperator, op: BaseOperator, resolved: dict[str, Any], context: Context) -> None:
    task._render_unmapped_template_fields(
        op, resolved_kwargs=resolved, context=context, jinja_env=task.get_template_env()
    )


def test_import_expand_kwargs_upstream_rows_resolve_unwrapped(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: up, uses: {OP}, with: {{payload: x}}}}
        - {{id: t, uses: {OP}, with: {{$expand: {{$x: up}}}}}}
        """,
    )
    rows = [{"payload": "{{ ds }}", "note": "n"}]
    with mock.patch.object(PlainXComArg, "resolve", autospec=True, return_value=rows):
        mapping, resolved = _resolve(t, 0)
    assert mapping == rows[0]  # Not wrapped, so the operator is constructed with the value.
    assert "payload" in resolved  # And rendering leaves it alone.
    assert "note" not in resolved  # Not a template field, so never rendered.


def test_import_mapped_instance_reads_no_file_by_suffix(mock_bundle):
    t = _import_mapped(
        mock_bundle, f"- {{id: t, uses: {OP}, with: {{payload: {{$t: q.sql}}, note: {{$expand: [1, 2]}}}}}}"
    )
    mapping, resolved = _resolve(t, 0)
    op = t.unmap(mapping)  # The instance that renders.
    assert op.template_ext == ()
    assert op.template_fields == ("payload",)
    # With the class's template_ext, this would look for a template file named q.sql.
    _render(t, op, resolved, {})
    assert op.payload == "q.sql"


class _CheckedOperator(BaseOperator):
    """An operator that checks a templated argument's type when constructed."""

    template_fields = ("when",)

    def __init__(self, *, when: str, **kwargs):
        if not isinstance(when, str):
            raise TypeError(f"expected str, got {type(when).__name__}")
        super().__init__(**kwargs)
        self.when = when

    def execute(self, context):
        pass


OP_CHECKED = f"{__name__}.{_CheckedOperator.__name__}"


def test_import_expand_kwargs_literal_row_reaches_constructor_unwrapped(mock_bundle):
    t = _import_mapped(
        mock_bundle, f"- {{id: t, uses: {OP_CHECKED}, with: {{$expand: [{{when: '{{{{ ds }}}}'}}]}}}}"
    )
    mapping, resolved = _resolve(t, 0)
    op = t.unmap(mapping)  # Constructed before anything renders.
    assert op.when == "{{ ds }}"
    _render(t, op, resolved, {"ds": "2024-01-01"})
    assert op.when == "{{ ds }}"


def test_import_expand_kwargs_literal_rows_coerce(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: up, uses: {OP_TEMPORAL}}}
        - {{id: t, uses: {OP_TEMPORAL}, with: {{$expand: [{{cutoff: 2024-01-01}}, {{$x: up}}]}}}}
        """,
    )
    literal_row, xcom_row = t.expand_input.value
    assert isinstance(literal_row["cutoff"], datetime.datetime)  # Coerced by its key.
    assert type(xcom_row) is PlainXComArg  # No template fields, so nothing to keep literal.


def test_import_expand_kwargs_marker_on_untemplated_key_errors(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: up, uses: {OP}, with: {{payload: x}}}}
            - {{id: t, uses: {OP}, with: {{$expand: [{{note: {{$x: up}}}}]}}}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("not ['note'] in an $expand row" in e.message for e in result.errors)


def test_import_expand_unknown_argument_errors(mock_bundle):
    definition = _def(
        mock_bundle, "dag.yaml", _doc(f"- {{id: t, uses: {OP}, with: {{nope: {{$expand: [1]}}}}}}")
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any("unexpected keyword argument 'nope'" in e.message for e in result.errors)


def _stub_params(task) -> list[tuple[str, inspect._ParameterKind, object]]:
    return [(p.name, p.kind, p.default) for p in inspect.signature(task.python_callable).parameters.values()]


def test_import_run_expand(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: up, uses: {OP}, with: {{payload: x}}}}
        - {{id: t, run: {{region: eu, row: {{$expand: {{$x: up}}}}, n: {{$expand: [1, 2]}}}}}}
        """,
    )
    assert t.is_stub
    assert t.partial_kwargs["op_kwargs"] == {"region": "eu"}
    expand_input = t.op_kwargs_expand_input
    assert isinstance(expand_input, DictOfListsExpandInput)
    assert type(expand_input.value["row"]) is PlainXComArg
    assert expand_input.value["n"] == [1, 2]
    assert t.upstream_task_ids == {"up"}
    # Every run argument is a parameter, in order, mapped or not.
    kw = inspect.Parameter.KEYWORD_ONLY
    empty = inspect.Parameter.empty
    assert _stub_params(t) == [("region", kw, empty), ("row", kw, empty), ("n", kw, empty)]


def test_import_run_expand_kwargs_placeholder_defaults(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        """
        - id: t
          run:
            scale: {$: expand, default: 2}
            region: eu
            row: {$: expand}
            note: {$: expand, default: null}
            $expand: [{row: a}, {row: b, scale: 3}]
        """,
    )
    assert t.partial_kwargs["op_kwargs"] == {"region": "eu"}
    assert isinstance(t.op_kwargs_expand_input, ListOfDictsExpandInput)
    assert t.op_kwargs_expand_input.value == [{"row": "a"}, {"row": "b", "scale": 3}]
    # A default may come before a required parameter; the order stays the run arguments'.
    kw = inspect.Parameter.KEYWORD_ONLY
    empty = inspect.Parameter.empty
    assert _stub_params(t) == [
        ("scale", kw, 2),
        ("region", kw, empty),
        ("row", kw, empty),
        ("note", kw, None),
    ]


def test_import_run_stub_defaults_are_per_task(mock_bundle):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc("""
            - {id: a, run: {row: {$: expand, default: 1}, $expand: [{}]}}
            - {id: b, run: {row: {$: expand}, $expand: [{row: 2}]}}
            - {id: c, run: {row: 3}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    dag = result.dags[0]
    defaults = {tid: _stub_params(dag.get_task(tid))[0][2] for tid in ("a", "b", "c")}
    assert defaults == {"a": 1, "b": inspect.Parameter.empty, "c": inspect.Parameter.empty}


def test_import_run_expand_kwargs_rows(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: up, uses: {OP}, with: {{payload: x}}}}
        - {{id: t, run: {{row: {{$: expand}}, $expand: [{{row: {{$x: up}}}}, {{$x: up}}]}}}}
        """,
    )
    value_row, xcom_row = t.op_kwargs_expand_input.value
    assert type(value_row["row"]) is PlainXComArg
    assert type(xcom_row) is PlainXComArg  # A stub renders nothing, so nothing to keep literal.
    assert t.upstream_task_ids == {"up"}


@pytest.mark.parametrize(
    ("run", "message"),
    [
        pytest.param("{d: {$expand: [2024-01-01]}}", "must be JSON-serializable", id="element"),
        pytest.param(
            "{d: {$: expand, default: 2024-01-01}, $expand: [{d: 1}]}",
            "must be JSON-serializable",
            id="placeholder-default",
        ),
        pytest.param(
            "{d: {$: expand}, $expand: [{d: 2024-01-01}]}", "must be JSON-serializable", id="row-value"
        ),
    ],
)
def test_import_run_mapping_rejects_unbindable_value(mock_bundle, run, message):
    definition = _def(
        mock_bundle,
        "dag.yaml",
        _doc(f"""
            - {{id: up, uses: {OP}, with: {{payload: x}}}}
            - {{id: t, run: {run}}}
        """),
    )
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    assert any(message in e.message for e in result.errors), result.errors


def _make(*args, **kwargs):
    return SimpleNamespace(args=args, kwargs=kwargs)


def _make_factory(**kwargs):
    return functools.partial(_make, **kwargs)


def _delay(base: datetime.timedelta, extra: datetime.timedelta | None = None):
    return base, extra


def _get_iso_date():
    return "2024-01-01"


def _get_template():
    return "{{ ds }}"


def _get_dict():
    return {"k": "{{ ds }}"}


class _Templated:
    template_fields = ("x",)


def _make_operator():
    return _RecordingOperator(task_id="made")


def _make_operator_quietly():
    _RecordingOperator(task_id="made")


def _make_task_group():
    return TaskGroup("made")


def _fail():
    raise RuntimeError("boom")


def _callback(context):
    pass


class _Namespace:
    operator = _RecordingOperator
    timetable = OnceTimetable

    class Nested:
        @classmethod
        def make(cls, *args):
            return _make(*args)


M = __name__


def _import_one(mock_bundle, tasks: str, *, extra: str = ""):
    definition = _def(mock_bundle, "dag.yaml", _doc(tasks, extra=extra))
    return YamlDagImporter().import_definition(definition, bundle=mock_bundle)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(f"{{$import: {M}._make}}", _make, id="value"),
        pytest.param(f"{{$import: {M}._make, args: []}}", _make(), id="empty-args"),
        pytest.param(f"{{$import: {M}._make, args: }}", _make(), id="null-args"),
        pytest.param(f"{{$import: {M}._make, kwargs: }}", _make(), id="null-kwargs"),
        pytest.param(f"{{$import: {M}._make, args: [1], kwargs: {{x: 2}}}}", _make(1, x=2), id="both"),
        pytest.param(
            f"{{$import: {{$import: {M}._make_factory, kwargs: {{x: 1}}}}, args: []}}",
            _make(x=1),
            id="call-a-call-result",
        ),
        pytest.param(
            f"{{$import: {M}._make, kwargs: {{x: {{$import: {M}._make, args: [1]}}}}}}",
            _make(x=_make(1)),
            id="nested-call-argument",
        ),
        pytest.param(
            f"{{$import: {M}._make, args: [{{$const: {{$x: 1}}}}, {{$f: note.txt}}, [{{$import: {M}._make}}]]}}",
            _make({"$x": 1}, "hello", [_make]),
            id="markers-in-arguments",
        ),
    ],
)
def test_import_import_marker(mock_bundle, value, expected):
    (mock_bundle.path / "note.txt").write_text("hello")
    result = _import_one(mock_bundle, f"- {{id: t, uses: {OP}, with: {{payload: x, note: {value}}}}}")
    assert result.success, result.errors
    assert result.dags[0].get_task("t").note == expected  # Any field takes $import, not only templated ones.


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(f"{{$import: '{M}:_make'}}", _make, id="top-level"),
        pytest.param(f"{{$import: '{M}:_Namespace.Nested'}}", _Namespace.Nested, id="nested-class"),
        pytest.param(f"{{$import: '{M}:_Namespace.Nested.make', args: [1]}}", _make(1), id="classmethod"),
        pytest.param(
            "{$import: 'airflow.sdk:DeadlineReference.DAGRUN_QUEUED_AT'}",
            DeadlineReference.DAGRUN_QUEUED_AT,
            id="deadline-class-attribute",
        ),
        pytest.param(
            "{$import: 'airflow.sdk:DeadlineReference.AVERAGE_RUNTIME', kwargs: {max_runs: 5}}",
            DeadlineReference.AVERAGE_RUNTIME(max_runs=5),
            id="deadline-classmethod",
        ),
    ],
)
def test_import_import_nested_attribute(mock_bundle, value, expected):
    result = _import_one(mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: {value}}}}}")
    assert result.success, result.errors
    assert result.dags[0].get_task("t").note == expected


def test_import_uses_nested_attribute(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        f"- {{id: t, uses: '{M}:_Namespace.operator'}}",
        extra=f"schedule: {{uses: '{M}:_Namespace.timetable'}}\n",
    )
    assert isinstance(dag.get_task("t"), _RecordingOperator)
    assert isinstance(dag.timetable, OnceTimetable)


@pytest.fixture
def lazy_package(mock_bundle, monkeypatch):
    """A package whose ``__init__`` imports none of its submodules."""
    name = "yaml_import_lazy_package"
    package = mock_bundle.path / name
    package.mkdir()
    (package / "__init__.py").write_text("")
    (package / "child.py").write_text("class Holder:\n    value = 'v'\n")
    (package / "broken.py").write_text("import yaml_import_missing_dependency\n")
    monkeypatch.syspath_prepend(str(mock_bundle.path))
    yield name
    for module in [m for m in sys.modules if m.partition(".")[0] == name]:
        del sys.modules[module]


@pytest.mark.parametrize(
    ("attr_path", "get_expected"),
    [
        pytest.param("child", lambda name: sys.modules[f"{name}.child"], id="submodule"),
        pytest.param("child.Holder.value", lambda name: "v", id="attribute-of-submodule"),
    ],
)
def test_import_colon_path_imports_submodule(mock_bundle, lazy_package, attr_path, get_expected):
    result = _import_one(
        mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: {{$import: '{lazy_package}:{attr_path}'}}}}}}"
    )
    assert result.success, result.errors
    assert result.dags[0].get_task("t").note == get_expected(lazy_package)


@pytest.mark.parametrize("module", ["math", "{}", "{}.child"], ids=["top-level", "package", "submodule"])
def test_import_path_with_trailing_colon_is_module(mock_bundle, lazy_package, module):
    name = module.format(lazy_package)
    result = _import_one(mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: {{$import: '{name}:'}}}}}}")
    assert result.success, result.errors
    assert result.dags[0].get_task("t").note is sys.modules[name]


@pytest.mark.parametrize(
    ("path", "message"),
    [
        pytest.param("{0}:nope", "module '{0}' has no attribute 'nope'", id="no-such-submodule"),
        pytest.param("{}:broken", "No module named 'yaml_import_missing_dependency'", id="broken-submodule"),
        pytest.param("{}.broken:", "No module named 'yaml_import_missing_dependency'", id="broken-module"),
        pytest.param("{}.child", 'Module "{}" does not define a "child" attribute/class', id="dotted-path"),
    ],
)
def test_import_submodule_errors(mock_bundle, lazy_package, path, message):
    result = _import_one(
        mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: {{$import: '{path.format(lazy_package)}'}}}}}}"
    )
    assert not result.dags
    assert any(message.format(lazy_package) in e.message for e in result.errors), result.errors


@pytest.mark.parametrize(
    "path",
    [
        pytest.param(":name", id="no-module"),
        pytest.param(f"{M}:_Namespace:Nested", id="two-colons"),
        pytest.param(f"{M}:_Namespace..Nested", id="empty-attribute-name"),
        pytest.param(f".{M}:_Namespace", id="relative-module"),
    ],
)
def test_import_malformed_nested_path_errors(mock_bundle, path):
    result = _import_one(mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: {{$import: '{path}'}}}}}}")
    assert not result.dags
    message = f"{path!r} is not a valid 'module:attr' import path"
    assert any(message in e.message for e in result.errors), result.errors


def test_import_missing_nested_attribute_errors(mock_bundle):
    path = f"{M}:_Namespace.Nested.nope"
    result = _import_one(mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: {{$import: '{path}'}}}}}}")
    assert not result.dags
    message = "type object 'Nested' has no attribute 'nope'"
    assert any(message in e.message for e in result.errors), result.errors


def test_import_import_coerces_call_arguments(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP}, with: {{note: {{$import: {M}._delay, args: [1h], kwargs: {{extra: PT30M}}}}}}}}",
    )
    assert result.success, result.errors
    assert result.dags[0].get_task("t").note == (datetime.timedelta(hours=1), datetime.timedelta(minutes=30))


def test_import_import_result_is_not_coerced(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP_TEMPORAL}, with: {{cutoff: {{$import: {M}._get_iso_date, args: []}}}}}}",
    )
    assert result.success, result.errors
    assert result.dags[0].get_task("t").cutoff == "2024-01-01"


def test_import_import_does_not_make_field_render(mock_bundle):
    result = _import_one(
        mock_bundle, f"- {{id: t, uses: {OP}, with: {{payload: {{$import: {M}._get_template, args: []}}}}}}"
    )
    assert result.success, result.errors
    t = result.dags[0].get_task("t")
    assert t.payload == "{{ ds }}"
    assert "payload" not in t.template_fields


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(f"{{$import: {M}._get_template, args: []}}", "{{ ds }}", id="string"),
        pytest.param(f"{{$import: {M}._get_dict, args: []}}", {"k": "{{ ds }}"}, id="dict"),
        pytest.param(f"{{$import: {M}._Templated}}", _Templated, id="templated-class"),
        pytest.param(f"{{$import: {M}._get_template}}", _get_template, id="not-called"),
    ],
)
def test_import_import_is_literal_in_rendered_field(mock_bundle, value, expected):
    result = _import_one(
        mock_bundle, f"- {{id: t, uses: {OP}, with: {{payload: {{a: {{$t: '{{{{ ds }}}}'}}, b: {value}}}}}}}"
    )
    assert result.success, result.errors
    payload = result.dags[0].get_task("t").payload
    assert payload["a"] == "{{ ds }}"
    assert isinstance(payload["b"], LiteralValue)
    assert payload["b"].value == expected


def test_import_import_in_expand_kwargs_row(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"- {{id: t, uses: {OP}, with: {{$expand: [{{note: {{$import: {M}._make, args: [1]}}}}]}}}}",
    )
    assert t.expand_input.value == [{"note": _make(1)}]


@pytest.mark.parametrize("func", ["_make_operator", "_make_operator_quietly", "_make_task_group"])
def test_import_import_creating_task_errors(mock_bundle, func):
    result = _import_one(
        mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: {{$import: {M}.{func}, args: []}}}}}}"
    )
    assert not result.dags
    assert any("the call created a task or task group" in e.message for e in result.errors)


def test_import_import_call_failure_names_import(mock_bundle):
    result = _import_one(
        mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: {{$import: {M}._fail, args: []}}}}}}"
    )
    assert not result.dags
    assert any(f"$import '{M}._fail': the call raised RuntimeError: boom" in e.message for e in result.errors)


@pytest.mark.parametrize("path", ["yaml_import_broken_module.f", "yaml_import_broken_module:f"])
def test_import_import_error_inside_module_is_reported_as_is(mock_bundle, monkeypatch, path):
    (mock_bundle.path / "yaml_import_broken_module.py").write_text(
        "import yaml_import_missing_dependency\nf = 1\n"
    )
    monkeypatch.syspath_prepend(str(mock_bundle.path))
    result = _import_one(mock_bundle, f"- {{id: t, uses: {OP}, with: {{note: {{$import: '{path}'}}}}}}")
    assert not result.dags
    assert any("No module named 'yaml_import_missing_dependency'" in e.message for e in result.errors)


def test_import_import_mapping_elsewhere_is_literal(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP}, executor_config: {{$import: {M}._make}}}}",
        extra=f"params: {{p: {{$import: {M}._make}}}}\n",
    )
    assert result.success, result.errors
    dag = result.dags[0]
    assert dag.params["p"] == {"$import": f"{M}._make"}
    assert dag.get_task("t").executor_config == {"$import": f"{M}._make"}


def test_import_callbacks(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"""
        - id: op
          uses: {OP}
          on_success_callback: {{$import: {M}._callback}}
          on_retry_callback:
            - {{$import: {M}._callback}}
            - {{$import: {M}._make_factory, kwargs: {{x: 1}}}}
        """,
        extra=f"on_failure_callback: [{{$import: {M}._callback}}]\non_success_callback: {{$import: {M}._callback}}\n",
    )
    assert result.success, result.errors
    dag = result.dags[0]
    assert dag.on_failure_callback == [_callback]
    assert dag.on_success_callback is _callback
    assert dag.has_on_failure_callback
    assert dag.has_on_success_callback
    op = dag.get_task("op")
    assert op.on_success_callback == [_callback]
    first, second = op.on_retry_callback
    assert first is _callback
    assert second() == _make(x=1)


_ORDERS = Asset(name="orders", uri="s3://warehouse/orders")


def test_import_inlets_outlets(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"""
        - id: op
          uses: {OP}
          inlets: {{$import: {M}._ORDERS}}
          outlets:
            - $import: {M}._ORDERS
            - $import: airflow.sdk.Asset
              kwargs: {{name: raw, uri: "s3://warehouse/raw"}}
        """,
    )
    assert result.success, result.errors
    op = result.dags[0].get_task("op")
    assert op.inlets == [_ORDERS]
    assert op.outlets == [_ORDERS, Asset(name="raw", uri="s3://warehouse/raw")]


def test_import_callback_through_template_per_task(mock_bundle):
    result = _import_one(
        mock_bundle,
        """
        - {id: a, extends: base}
        - {id: b, extends: base}
        - {id: c, extends: base, on_failure_callback: null}
        """,
        extra=f"templates:\n  base:\n    uses: {OP}\n    on_failure_callback: {{$import: {M}._make_factory, args: []}}\n",
    )
    assert result.success, result.errors
    dag = result.dags[0]
    (a,), (b,) = dag.get_task("a").on_failure_callback, dag.get_task("b").on_failure_callback
    assert a() == b() == _make()
    assert a is not b
    assert not dag.get_task("c").on_failure_callback


@pytest.mark.parametrize(
    ("tasks", "extra"),
    [
        pytest.param(
            f"- {{id: t, uses: {OP}, on_failure_callback: {{$import: {M}._make, args: []}}}}", "", id="task"
        ),
        pytest.param("[]", f"on_success_callback: [{{$import: {M}._make, args: []}}]\n", id="dag"),
    ],
)
def test_import_called_callback_must_return_callable(mock_bundle, tasks, extra):
    result = _import_one(mock_bundle, tasks, extra=extra)
    assert not result.dags
    assert any(
        f"calling $import '{M}._make' returned a SimpleNamespace, which is not callable; "
        f"to use '{M}._make' itself, drop 'args' and 'kwargs'" in e.message
        for e in result.errors
    )


def _import_dag(mock_bundle, tasks: str, *, extra: str = ""):
    definition = _def(mock_bundle, "dag.yaml", _doc(tasks, extra=extra))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert result.success, result.errors
    (dag,) = result.dags
    return dag


def _iter_child_ids(task_group) -> list:
    """Each group's children in order, nested, since serialized dicts compare without order."""
    return [
        (key, _iter_child_ids(child)) if isinstance(child, TaskGroup) else key
        for key, child in task_group.children.items()
    ]


def _assert_same_structure(dag, expected):
    assert TaskGroupSerialization.serialize_task_group(dag.task_group) == (
        TaskGroupSerialization.serialize_task_group(expected.task_group)
    )
    assert _iter_child_ids(dag.task_group) == _iter_child_ids(expected.task_group)
    assert {t.task_id: t.upstream_task_ids for t in dag.tasks} == {
        t.task_id: t.upstream_task_ids for t in expected.tasks
    }


def test_import_groups_build_as_in_python(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        f"""
        - id: start
        - group: extract
          needs: [start]
          tooltip: Extract it
          tasks:
            - {{id: orders, uses: {OP}, with: {{payload: o}}}}
            - {{id: customers, uses: {OP}, with: {{payload: c}}}}
        - group: transform
          tasks:
            - {{id: clean, uses: {OP}, with: {{payload: {{$x: extract.orders}}}}}}
            - group: checks
              prefix_group_id: false
              ui_color: red
              group_display_name: Checks
              tasks:
                - {{id: row_count, needs: [..clean]}}
        - {{id: load, needs: [transform, extract]}}
        """,
    )

    with DAG("expected", schedule=None) as expected:
        start = EmptyOperator(task_id="start")
        with TaskGroup("extract", tooltip="Extract it") as extract:
            orders = _RecordingOperator(task_id="orders", payload="o")
            _RecordingOperator(task_id="customers", payload="c")
        with TaskGroup("transform") as transform:
            clean = _RecordingOperator(task_id="clean", payload=orders.output)
            with TaskGroup("checks", prefix_group_id=False, ui_color="red", group_display_name="Checks"):
                row_count = EmptyOperator(task_id="row_count")
        load = EmptyOperator(task_id="load")
        clean >> row_count
        start >> extract
        transform >> load
        extract >> load

    _assert_same_structure(dag, expected)


def test_import_group_needs_apply_from_the_innermost_group_out(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        """
        - id: start
        - group: outer
          needs: [start]
          tasks:
            - id: a
            - group: inner
              needs: [.a]
              tasks: [{id: b}]
        """,
    )
    with DAG("expected", schedule=None) as expected:
        start = EmptyOperator(task_id="start")
        with TaskGroup("outer") as outer:
            a = EmptyOperator(task_id="a")
            with TaskGroup("inner") as inner:
                EmptyOperator(task_id="b")
        a >> inner
        start >> outer

    _assert_same_structure(dag, expected)
    assert dag.get_task("outer.inner.b").upstream_task_ids == {
        "outer.a"
    }  # Not start: outer.a is outer's root.


def test_import_group_template_reused_with_arguments(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        f"""
        - group: eu
          extends: [regional_load]
          with: {{region: eu}}
        - group: us
          extends: [regional_load]
          with: {{region: us}}
        - id: publish
          needs: [eu, us]
          uses: {OP}
          with: {{payload: {{$x: eu.load}}}}
        """,
        extra=textwrap.dedent(f"""\
            templates:
              regional_load:
                tooltip: Load one region
                tasks:
                  - {{id: extract, uses: {OP}, with: {{payload: {{$arg: region}}}}}}
                  - {{id: load, uses: {OP}, with: {{payload: {{$x: .extract}}}}}}
            """),
    )
    assert dag.get_task("eu.extract").payload == "eu"
    assert dag.get_task("us.extract").payload == "us"
    assert dag.get_task("us.load").payload.operator is dag.get_task("us.extract")
    assert dag.task_group.children["eu"].tooltip == "Load one region"
    assert dag.get_task("publish").upstream_task_ids == {"eu.load", "us.load"}


def test_import_python_objects_in_group(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        f"""
        - group: g
          extends: [with_callback]
          with:
            factory: {{$import: {M}._make_factory, kwargs: {{x: 1}}}}
        """,
        extra=textwrap.dedent(f"""\
            templates:
              with_callback:
                tasks:
                  - id: op
                    uses: {OP}
                    with: {{note: {{$arg: factory}}}}
                    on_success_callback: {{$import: {M}._callback}}
                    outlets: {{$import: {M}._ORDERS}}
            """),
    )
    op = dag.get_task("g.op")
    assert op.note() == _make(x=1)
    assert op.on_success_callback == [_callback]
    assert op.outlets == [_ORDERS]


def test_import_group_children_keep_document_order(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        f"""
        - group: g
          tasks:
            - {{id: a, uses: {OP}, with: {{payload: x}}}}
            - {{id: b, uses: {OP}, with: {{payload: {{$x: c}}}}}}
        - {{id: c, uses: {OP}, with: {{payload: {{$x: g.a}}}}}}
        """,
    )
    assert _iter_child_ids(dag.task_group) == [("g", ["g.a", "g.b"]), "c"]


def test_import_group_doc_md_is_literal(mock_bundle, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    tmp_path.joinpath("notes.md").write_text("from a file")
    dag = _import_dag(mock_bundle, "- {group: g, doc_md: notes.md, tasks: [{id: a}]}")
    assert dag.task_group.children["g"].doc_md == "notes.md"


def test_import_group_doc_md_reads_file_next_to_document(mock_bundle):
    mock_bundle.path.joinpath("notes.md").write_text("# Extract\nRead from a file.")
    dag = _import_dag(mock_bundle, "- {group: g, doc_md: {$f: notes.md}, tasks: [{id: a}]}")
    assert dag.task_group.children["g"].doc_md == "# Extract\nRead from a file."


def test_import_code_and_mapped_tasks_in_group(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        f"""
        - group: g
          tasks:
            - {{id: r, run: {{a: 1}}}}
            - {{id: m, uses: {OP}, with: {{payload: {{$expand: [1, 2]}}}}}}
            - {{id: k, uses: {OP}, with: {{$expand: [{{payload: 1}}]}}}}
        """,
    )
    r, m, k = (dag.get_task(f"g.{name}") for name in "rmk")
    assert r.is_stub
    assert isinstance(m, MappedOperator)
    assert isinstance(k, MappedOperator)
    assert {t.task_group.group_id for t in (r, m, k)} == {"g"}


def test_import_join_id_clash_fails_the_build(mock_bundle):
    definition = _def(mock_bundle, "dag.yaml", _doc("- {group: g, tasks: [{id: upstream_join_id}]}"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    assert not result.dags
    (error,) = result.errors
    assert "g.upstream_join_id" in error.message


@pytest.mark.parametrize("where", ["with: {task_group: g}", "task_group: g"])
def test_import_task_group_argument_points_to_group_items(mock_bundle, where):
    definition = _def(mock_bundle, "dag.yaml", _doc(f"- {{id: a, uses: {OP}, {where}}}"))
    result = YamlDagImporter().import_definition(definition, bundle=mock_bundle)
    (error,) = result.errors
    assert "put the task in the 'tasks:' of a 'group:' item" in error.message


class _TypedOperator(BaseOperator):
    """An operator with typed and untyped arguments, and a templated one."""

    template_fields = ("payload",)

    def __init__(
        self,
        *,
        count: int | None = None,
        flag: bool = False,
        wait: datetime.timedelta | float = 0,
        payload: str | dict | None = None,
        untyped=None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.count = count
        self.flag = flag
        self.wait = wait
        self.payload = payload
        self.untyped = untyped


OP_TYPED = f"{__name__}.{_TypedOperator.__name__}"


def _add(first: int, *, second: int | str):
    return first, second


@pytest.fixture
def _environment(monkeypatch):
    for name, value in {"N": "3", "YES": "True", "WAIT": "1h", "TPL": "{{ ds }}", "WORD": "abc"}.items():
        monkeypatch.setenv(name, value)


@pytest.mark.usefixtures("_environment")
def test_import_envsub_converts_whole_operator_arguments(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"""
        - id: t
          uses: {OP_TYPED}
          with:
            count: {{$envsub: "${{N}}"}}
            flag: {{$envsub: "${{YES}}"}}
            wait: {{$envsub: "${{WAIT}}"}}
            untyped: {{$envsub: "${{N}}"}}
            payload: {{a: {{$envsub: "${{N}}"}}}}
        """,
    )
    assert result.success, result.errors
    t = result.dags[0].get_task("t")
    assert (t.count, t.flag, t.wait) == (3, True, datetime.timedelta(hours=1))
    assert t.untyped == "3"
    assert t.payload == {"a": "3"}


@pytest.mark.usefixtures("_environment")
def test_import_envsub_is_literal_unless_wrapped_in_template(mock_bundle):
    envsub = '{$envsub: "${TPL}"}'
    result = _import_one(
        mock_bundle,
        f"""
        - {{id: plain, uses: {OP_TYPED}, with: {{payload: {envsub}}}}}
        - {{id: beside, uses: {OP_TYPED}, with: {{payload: {{a: {{$t: x}}, b: {envsub}}}}}}}
        - {{id: template, uses: {OP_TYPED}, with: {{payload: {{$t: {envsub}}}}}}}
        """,
    )
    assert result.success, result.errors
    dag = result.dags[0]
    assert dag.get_task("plain").payload == "{{ ds }}"
    assert "payload" not in dag.get_task("plain").template_fields
    beside = dag.get_task("beside").payload["b"]
    assert isinstance(beside, LiteralValue)
    assert beside.value == "{{ ds }}"
    assert dag.get_task("template").payload == "{{ ds }}"
    assert "payload" in dag.get_task("template").template_fields


@pytest.mark.usefixtures("_environment")
def test_import_envsub_in_dag_and_task_level_arguments(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"""
        - id: t
          uses: {OP_TYPED}
          retries: {{$envsub: "${{N}}"}}
          retry_delay: {{$envsub: "${{WAIT}}"}}
          owner: {{$envsub: "${{WORD}}"}}
          execution_timeout: {{$const: 1h}}
          executor_config: {{$const: {{$envsub: x}}}}
        - {{id: r, run: {{a: {{$envsub: "${{N}}"}}}}, retries: {{$envsub: "${{N}}"}}}}
        """,
        extra="""max_active_runs: {$envsub: "${N}"}
fail_fast: {$envsub: "${YES}"}
dagrun_timeout: {$envsub: "${WAIT}"}
tags: [a, {$envsub: "${WORD}"}]
params: {p: {$const: {$x: 1}}, q: {$ref: x}, r: {$envsub: "${N}"}}
""",
    )
    assert result.success, result.errors
    dag = result.dags[0]
    assert (dag.max_active_runs, dag.fail_fast) == (3, True)
    assert dag.dagrun_timeout == datetime.timedelta(hours=1)
    assert dag.tags == {"a", "abc"}
    assert dag.params.dump() == {"p": {"$x": 1}, "q": {"$ref": "x"}, "r": "3"}
    t = dag.get_task("t")
    assert (t.retries, t.retry_delay, t.owner) == (3, datetime.timedelta(hours=1), "abc")
    assert t.execution_timeout == datetime.timedelta(hours=1)
    assert t.executor_config == {"$envsub": "x"}
    assert dag.get_task("r").retries == 3
    assert dag.get_task("r").op_kwargs == {"a": "3"}  # A handler takes the string.


def _build_typed_operator(**kwargs):
    return _TypedOperator(**kwargs)


@pytest.mark.usefixtures("_environment")
def test_import_envsub_task_level_argument_when_uses_is_a_function(mock_bundle):
    result = _import_one(
        mock_bundle, f'- {{id: t, uses: {__name__}._build_typed_operator, retries: {{$envsub: "${{N}}"}}}}'
    )
    assert result.success, result.errors
    assert result.dags[0].get_task("t").retries == 3


class _TypedTimetable(OnceTimetable):
    def __init__(self, count: int, other: Any = None):
        super().__init__()
        self.count = count
        self.other = other


@pytest.mark.usefixtures("_environment")
def test_import_envsub_in_timetable_arguments(mock_bundle):
    result = _import_one(
        mock_bundle,
        "- {id: a}",
        extra=f"""schedule:
  uses: {__name__}._TypedTimetable
  with:
    count: {{$envsub: "${{N}}"}}
    other: [{{$const: {{$envsub: x}}}}, {{$f: x}}]
""",
    )
    assert result.success, result.errors
    timetable = result.dags[0].timetable
    assert timetable.count == 3
    assert timetable.other == [{"$envsub": "x"}, {"$f": "x"}]  # Another marker is a literal here.


@pytest.mark.usefixtures("_environment")
def test_import_envsub_in_import_arguments(mock_bundle):
    call = (
        f'{{$import: {M}._add, args: [{{$envsub: "${{N}}"}}], kwargs: {{second: {{$envsub: "${{TPL}}"}}}}}}'
    )
    result = _import_one(mock_bundle, f"- {{id: t, uses: {OP_TYPED}, with: {{untyped: {call}}}}}")
    assert result.success, result.errors
    assert result.dags[0].get_task("t").untyped == (3, "{{ ds }}")


@pytest.mark.usefixtures("_environment")
def test_import_envsub_in_import_arguments_of_builtin(mock_bundle):
    call = '{$import: builtins.int, args: [{$envsub: "${N}"}]}'
    result = _import_one(mock_bundle, f"- {{id: t, uses: {OP_TYPED}, with: {{untyped: {call}}}}}")
    assert result.success, result.errors
    assert result.dags[0].get_task("t").untyped == 3


@pytest.mark.usefixtures("_environment")
def test_import_envsub_in_expansion(mock_bundle):
    n = '{$envsub: "${N}"}'
    t = _import_mapped(
        mock_bundle, f"- {{id: t, uses: {OP_TYPED}, with: {{count: {{$expand: [1, {n}]}}, untyped: {n}}}}}"
    )
    assert t.expand_input.value == {"count": [1, 3]}
    assert t.partial_kwargs["untyped"] == "3"
    t = _import_mapped(
        mock_bundle, f"- {{id: t, uses: {OP_TYPED}, with: {{$expand: [{{count: {n}, payload: {n}}}]}}}}"
    )
    ((row),) = t.expand_input.value
    assert row["count"] == 3
    assert isinstance(row["payload"], LiteralValue)
    assert row["payload"].value == "3"


@pytest.mark.usefixtures("_environment")
def test_import_envsub_in_run_expansion(mock_bundle):
    n = '{$envsub: "${N}"}'
    t = _import_mapped(mock_bundle, f"- {{id: t, run: {{a: {{$expand: [1, {n}]}}}}}}")
    assert t.op_kwargs_expand_input.value == {"a": [1, "3"]}


@pytest.mark.usefixtures("_environment")
def test_import_envsub_in_zip_and_placeholder_defaults(mock_bundle):
    t = _import_mapped(
        mock_bundle,
        f"""
        - {{id: up, run: {{}}}}
        - id: t
          uses: {OP}
          with: {{payload: {{$expand: {{$zip: [{{$x: up}}, {{$x: up}}], default: {{$envsub: "${{WORD}}"}}}}}}}}
        """,
    )
    assert t.expand_input.value["payload"].fillvalue == "abc"
    t = _import_mapped(
        mock_bundle,
        """
        - {id: up, run: {}}
        - {id: t, run: {a: {$: expand}, b: {$: expand, default: {$envsub: "${WORD}"}}, $expand: {$x: up}}}
        """,
    )
    assert _stub_params(t)[1] == ("b", inspect.Parameter.KEYWORD_ONLY, "abc")


@pytest.mark.usefixtures("_environment")
def test_import_dag_doc_md_from_envsub(mock_bundle, monkeypatch):
    monkeypatch.setenv("DOC", "notes.md")
    (mock_bundle.path / "notes.md").write_text("# Notes")
    for value, expected in {
        '{$envsub: "${DOC}"}': "notes.md",  # A string, even one ending in .md, is not a path.
        '{$f: {$envsub: "${DOC}"}}': "# Notes",
        "{$const: notes.md}": "notes.md",
    }.items():
        result = _import_one(mock_bundle, "- {id: a}", extra=f"doc_md: {value}\n")
        assert result.success, result.errors
        assert result.dags[0].doc_md == expected


@pytest.mark.usefixtures("_environment")
@pytest.mark.parametrize(
    ("task", "extra", "message"),
    [
        pytest.param(
            f'{{id: t, uses: {OP_TYPED}, with: {{count: {{$envsub: "${{WORD}}"}}}}}}',
            "",
            "task 't': argument 'count' takes int | None, but $envsub gave 'abc'",
            id="with",
        ),
        pytest.param(
            '{id: t, retries: {$envsub: "${WORD}"}}',
            "",
            "task 't': argument 'retries' takes",
            id="task-level",
        ),
        pytest.param(
            "{id: t}", 'fail_fast: {$envsub: "${N}"}\n', "Dag: argument 'fail_fast' takes", id="dag"
        ),
        pytest.param(
            "{id: t}", 'tags: [{$envsub: "${NO}"}]\n', "'NO' used in $envsub is not set", id="unset"
        ),
        pytest.param("{id: t, doc_md: {$f: x}}", "", "marker key '$f' may only be used", id="other-marker"),
        pytest.param(
            '{id: t, params: {p: {$const: 1, $envsub: "${N}"}}}', "", "only one '$' marker", id="two-markers"
        ),
    ],
)
def test_import_envsub_errors(mock_bundle, monkeypatch, task, extra, message):
    monkeypatch.delenv("NO", raising=False)
    result = _import_one(mock_bundle, f"- {task}", extra=extra)
    assert not result.dags
    assert any(message in e.message for e in result.errors), result.errors


def test_import_envsub_mapping_stays_literal_in_older_version(mock_bundle):
    body = _doc(
        f"- {{id: t, uses: {OP}, executor_config: {{$envsub: '${{NO}}'}}}}",
        schema="https://airflow.apache.org/schemas/dag/2026-10-30.json",
    )
    result = YamlDagImporter().import_definition(_def(mock_bundle, "dag.yaml", body), bundle=mock_bundle)
    assert result.success, result.errors
    assert result.dags[0].get_task("t").executor_config == {"$envsub": "${NO}"}


@pytest.mark.usefixtures("_environment")
def test_import_envsub_in_group(mock_bundle):
    mock_bundle.path.joinpath("abc.md").write_text("# From a file")
    dag = _import_dag(
        mock_bundle,
        f"""
        - group: {{$envsub: "g_${{WORD}}"}}
          tooltip: {{$envsub: "${{WORD}}"}}
          doc_md: {{$f: {{$envsub: "${{WORD}}.md"}}}}
          with:
            n: {{$envsub: "${{N}}"}}
            many: {{items: [{{$envsub: "${{N}}"}}]}}
          tasks:
            - {{id: typed, uses: {OP_TYPED}, with: {{count: {{$arg: n}}, untyped: {{$arg: n}}}}}}
            - {{id: part, uses: {OP_TYPED}, with: {{count: {{$arg: many, at: [items, 0]}}}}}}
            - {{id: code, run: {{a: {{$arg: n}}}}}}
        - {{group: h, doc_md: {{$envsub: "${{WORD}}.md"}}, tasks: [{{id: a}}]}}
        """,
    )
    group = dag.task_group.children["g_abc"]
    assert (group.tooltip, group.doc_md) == ("abc", "# From a file")
    assert dag.task_group.children["h"].doc_md == "abc.md"  # Used as written, as a plain string is.
    typed = dag.get_task("g_abc.typed")
    assert (typed.count, typed.untyped) == (3, "3")
    assert dag.get_task("g_abc.part").count == 3
    assert dag.get_task("g_abc.code").op_kwargs == {"a": "3"}


@pytest.mark.usefixtures("_environment")
def test_import_envsub_conversion_error_names_task_in_group(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"""
        - group: g
          with: {{n: {{$envsub: "${{WORD}}"}}}}
          tasks: [{{id: t, uses: {OP_TYPED}, with: {{count: {{$arg: n}}}}}}]
        """,
    )
    (error,) = result.errors
    assert "task 'g.t': argument 'count' takes" in error.message


def test_import_mapped_group_builds_as_in_python(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        f"""
        - {{id: regions, uses: {OP}, with: {{payload: [eu, us]}}}}
        - group: load_region
          with:
            bucket: raw
            region: {{$expand: {{$x: regions}}}}
          tasks:
            - {{id: extract, uses: {OP}, with: {{payload: {{$arg: region}}, note: {{$arg: bucket}}}}}}
            - {{id: load, uses: {OP}, with: {{payload: {{$x: .extract}}}}}}
        - {{id: summarize, uses: {OP}, with: {{payload: {{$x: load_region.load}}}}}}
        """,
    )

    with DAG("expected", schedule=None) as expected:
        regions = _RecordingOperator(task_id="regions", payload=["eu", "us"])

        @task_group
        def load_region(bucket, region):
            extract = _RecordingOperator(task_id="extract", payload=region, note=bucket)
            return _RecordingOperator(task_id="load", payload=extract.output)

        load = load_region.partial(bucket="raw").expand(region=regions.output)
        _RecordingOperator(task_id="summarize", payload=load.output)

    _assert_same_structure(dag, expected)
    group = dag.task_group.children["load_region"]
    assert isinstance(group, MappedTaskGroup)
    extract = dag.get_task("load_region.extract")
    assert isinstance(extract.payload, MappedArgument)
    assert extract.payload._input is group._expand_input
    assert extract.note == "raw"
    assert extract.template_fields == ("payload",)


def test_import_mapped_group_expand_kwargs(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        f"""
        - group: copy
          with:
            source: {{$: expand}}
            target: {{$: expand}}
            mode: append
            $expand: [{{source: a, target: b}}, {{target: d, extra: 1}}]
          tasks:
            - {{id: check, uses: {OP}, with: {{payload: {{$arg: target}}}}}}
            - {{id: copy, uses: {OP}, with: {{payload: {{$arg: source}}, note: {{$arg: mode}}}}}}
        """,
    )
    group = dag.task_group.children["copy"]
    assert isinstance(group, MappedTaskGroup)
    assert isinstance(group._expand_input, ListOfDictsExpandInput)
    check, copy = dag.get_task("copy.check"), dag.get_task("copy.copy")
    assert check.payload._input is copy.payload._input is group._expand_input
    assert copy.note == "append"

    # An element is read only by key, when a task reads it: a missing key fails
    # only the task reading it, and an extra key is ignored.
    context = {"ti": SimpleNamespace(map_index=1)}
    assert check.payload.resolve(context) == "d"
    with pytest.raises(KeyError, match="source"):
        copy.payload.resolve(context)


@pytest.mark.usefixtures("_environment")
def test_import_envsub_in_mapped_group(mock_bundle):
    n = '{$envsub: "${N}"}'
    dag = _import_dag(
        mock_bundle,
        f"""
        - group: g
          with: {{n: {{$expand: [1, {n}]}}}}
          tasks: [{{id: r, run: {{v: {{$arg: n}}}}}}]
        - group: h
          with: {{n: {{$: expand}}, $expand: [{{n: {n}}}]}}
          tasks: [{{id: r, run: {{v: {{$arg: n}}}}}}]
        """,
    )
    assert dag.task_group.children["g"]._expand_input.value == {"n": [1, "3"]}
    assert dag.task_group.children["h"]._expand_input.value == [{"n": "3"}]
    assert build_arg_bindings(dag.get_task("g.r")) == [
        {"name": "v", "kind": "param", "group_arg": {"group_id": "g", "key": "n"}}
    ]


def test_import_mapped_group_code_task_binds_group_argument(mock_bundle):
    dag = _import_dag(
        mock_bundle,
        """
        - group: g
          with:
            region: {$expand: [eu, us]}
            bucket: raw
          tasks:
            - {id: a, run: {region: {$arg: region}, bucket: {$arg: bucket}}}
        """,
    )
    assert build_arg_bindings(dag.get_task("g.a")) == [
        {"name": "region", "kind": "param", "group_arg": {"group_id": "g", "key": "region"}},
        {"name": "bucket", "kind": "literal", "value": "raw"},
    ]


def test_import_mapped_argument_on_untemplated_field_errors(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"""
        - group: g
          with: {{region: {{$expand: [eu, us]}}}}
          tasks:
            - {{id: a, uses: {OP}, with: {{note: {{$arg: region}}}}}}
        """,
    )
    assert not result.dags
    (error,) = result.errors
    assert "markers are only allowed on templated fields, not ['note']" in error.message


def test_import_mapped_group_task_with_trigger_rule_always_fails_the_build(mock_bundle):
    result = _import_one(
        mock_bundle,
        """
        - id: up
        - group: g
          with: {region: {$expand: {$x: up}}}
          tasks:
            - {id: a, trigger_rule: always}
        """,
    )
    assert not result.dags
    (error,) = result.errors
    assert "not allowed with trigger rule 'always'" in error.message


class _Notifier(BaseNotifier):
    template_fields = ("channel", "text", "tags")

    sent: list = []

    def __init__(self, channel="#default", text="{{ ds }}", tags=()):
        super().__init__()
        self.channel = channel
        self.text = text
        self.tags = tags

    def notify(self, context):
        self.sent.append((self.channel, self.text, self.tags))


def _team_notifier(team, text):
    return _Notifier(channel=team, text=text)


def _decorated_notifier(team, text):
    return _Notifier(channel=team, text=f"[{{{{ ds }}}}] {text}")


def _labelled_notifier(label):
    notifier = _Notifier()
    notifier.label = label
    return notifier


class _Pair(NamedTuple):
    a: str
    b: str


def _collection_notifier(item):
    notifier = _Notifier()
    notifier.template_fields = ("tuple_field", "set_field", "pair_field")
    notifier.tuple_field = (item, item)
    notifier.set_field = {item}
    notifier.pair_field = _Pair(item, item)
    return notifier


class _PlainPayload:
    def __init__(self, body="", template_fields=("body",)):
        self.body = body
        self.template_fields = template_fields


def _make_payload(body):
    return _PlainPayload(body=f"{body} {{{{ ds }}}}")


def _payload_notifier(payload):
    notifier = _Notifier()
    notifier.template_fields = ("payload",)
    notifier.payload = payload
    return notifier


def _get_channel():
    return "#{{ not_rendered }}"


@pytest.fixture(autouse=True)
def _clear_sent():
    _Notifier.sent = []


def _build_callback(mock_bundle, value: str):
    result = _import_one(mock_bundle, f"- {{id: t, uses: {OP}}}", extra=f"on_failure_callback: {value}\n")
    assert result.success, result.errors
    return result.dags[0].on_failure_callback


def test_import_templated_object_renders_only_t_values(mock_bundle):
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._Notifier, kwargs: {{channel: '#{{{{ ds }}}}', text: {{$t: 'on {{{{ ds }}}}'}}}}}}",
    )
    callback({"ds": "2024-01-01"})
    assert _Notifier.sent == [("#{{ ds }}", "on 2024-01-01", ())]


def test_import_templated_object_keeps_unset_defaults_rendering(mock_bundle):
    callback = _build_callback(mock_bundle, f"{{$import: {M}._Notifier, kwargs: {{channel: c}}}}")
    callback({"ds": "2024-01-01"})
    assert _Notifier.sent == [("c", "2024-01-01", ())]


def test_import_templated_object_context_holds_unwrapped_values(mock_bundle):
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._Notifier, kwargs: {{channel: '#{{{{ x }}}}', text: {{$t: '{{{{ channel }}}}'}}}}}}",
    )
    callback({})
    assert _Notifier.sent == [("#{{ x }}", "#{{ x }}", ())]


def test_import_templated_object_through_factory(mock_bundle):
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._team_notifier, kwargs: {{team: '{{{{ ds }}}}', text: {{$t: '{{{{ ds }}}}'}}}}}}",
    )
    callback({"ds": "2024-01-01"})
    assert _Notifier.sent == [("{{ ds }}", "2024-01-01", ())]


def test_import_templated_object_factory_made_string_renders(mock_bundle):
    callback = _build_callback(
        mock_bundle, f"{{$import: {M}._decorated_notifier, kwargs: {{team: etl, text: 'hi {{{{ ds }}}}'}}}}"
    )
    callback({"ds": "2024-01-01"})
    assert _Notifier.sent == [("etl", "[2024-01-01] hi 2024-01-01", ())]


def test_import_templated_object_factory_made_string_from_t_errors(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP}}}",
        extra=f"on_failure_callback: {{$import: {M}._decorated_notifier, kwargs: {{team: etl, text: {{$t: x}}}}}}\n",
    )
    assert not result.dags
    assert any(
        "the $t value of 'text' does not reach a templated field of the result unchanged" in e.message
        for e in result.errors
    )


def test_import_templated_object_t_on_untemplated_argument_errors(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP}}}",
        extra=f"on_failure_callback: {{$import: {M}._labelled_notifier, kwargs: {{label: {{$t: x}}}}}}\n",
    )
    assert not result.dags
    assert any(
        "the $t value of 'label' does not reach a templated field of the result" in e.message
        for e in result.errors
    )


def test_import_t_when_result_is_not_templated_object_errors(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP}, with: {{note: {{$import: {M}._make, kwargs: {{x: {{$t: y}}}}}}}}}}",
    )
    assert not result.dags
    assert any(
        "the $t value of 'x' does not reach a templated field of the result unchanged" in e.message
        for e in result.errors
    )


def test_import_templated_object_marks_containers(mock_bundle):
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._Notifier, kwargs: {{channel: [a, {{$t: '{{{{ ds }}}}'}}, '{{{{ ds }}}}'], "
        f"tags: {{$const: x}}}}}}",
    )
    callback({"ds": "2024-01-01"})
    assert _Notifier.sent == [(["a", "2024-01-01", "{{ ds }}"], "2024-01-01", "x")]


def test_import_templated_object_marks_tuple_set_and_namedtuple(mock_bundle):
    callback = _build_callback(
        mock_bundle, f"{{$import: {M}._collection_notifier, kwargs: {{item: '{{{{ ds }}}}'}}}}"
    )
    assert all(isinstance(c, LiteralValue) for c in callback.tuple_field)
    assert all(isinstance(c, LiteralValue) for c in callback.set_field)
    assert isinstance(callback.pair_field, _Pair)
    assert all(isinstance(c, LiteralValue) for c in callback.pair_field)


def test_import_templated_object_literal_sources(mock_bundle):
    (mock_bundle.path / "note.txt").write_text("{{ ds }}")
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._Notifier, kwargs: {{channel: {{$f: note.txt}}, "
        f"text: {{$import: {M}._get_channel, args: []}}, tags: [{{$const: '{{{{ ds }}}}'}}]}}}}",
    )
    callback({"ds": "2024-01-01"})
    assert _Notifier.sent == [("{{ ds }}", "#{{ not_rendered }}", ["{{ ds }}"])]


def test_import_t_file_renders_file_text(mock_bundle):
    (mock_bundle.path / "msg.txt").write_text("on {{ ds }}")
    callback = _build_callback(
        mock_bundle, f"{{$import: {M}._Notifier, kwargs: {{text: {{$t: {{$f: msg.txt}}}}}}}}"
    )
    callback({"ds": "2024-01-01"})
    assert _Notifier.sent == [("#default", "on 2024-01-01", ())]


def test_import_t_does_not_make_enclosing_field_render(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP}, with: {{payload: {{$import: {M}._Notifier, kwargs: {{text: {{$t: '{{{{ ds }}}}'}}}}}}}}}}",
    )
    assert result.success, result.errors
    task = result.dags[0].get_task("t")
    assert isinstance(task.payload, _Notifier)
    assert "payload" not in task.template_fields


def test_import_templated_object_nested_notifier_unchanged(mock_bundle):
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._Notifier, kwargs: {{text: {{$import: {M}._Notifier, kwargs: {{text: {{$t: '{{{{ ds }}}}'}}}}}}}}}}",
    )
    assert isinstance(callback.text, _Notifier)
    assert callback.text.text == "{{ ds }}"  # The inner object's $t stays a template.


def test_import_templated_object_nested_plain_object_is_marked(mock_bundle):
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._payload_notifier, kwargs: "
        f"{{payload: {{$import: {M}._PlainPayload, kwargs: {{body: '{{{{ ds }}}}'}}}}}}}}",
    )
    assert callback.payload.body == LiteralValue("{{ ds }}")


def test_import_templated_object_nested_plain_object_factory_string_renders(mock_bundle):
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._payload_notifier, kwargs: "
        f"{{payload: {{$import: {M}._make_payload, kwargs: {{body: x}}}}}}}}",
    )
    assert callback.payload.body == "x {{ ds }}"


class _Text(str):
    """A string that can be weakly referenced."""


_text_refs: list[weakref.ref[_Text]] = []


def _make_text():
    text = _Text("text")
    _text_refs.append(weakref.ref(text))
    return text


def _drop_text(text):
    return _Notifier()


def _check_text_is_alive():
    gc.collect()
    assert _text_refs
    assert all(ref() is not None for ref in _text_refs)
    return _Notifier()


def _pair_notifier(first, second):
    return _Notifier()


def test_import_templated_object_keeps_literal_strings_alive(mock_bundle):
    # Only the id marks a string as the document's, so a freed string's id could
    # be reused by a string a later call builds, which would then not render.
    _text_refs.clear()
    result = _import_one(
        mock_bundle,
        f"""\
- id: a
  uses: {OP}
  with:
    payload:
      $import: {M}._pair_notifier
      kwargs:
        first: {{$import: {M}._drop_text, kwargs: {{text: {{$import: {M}._make_text, kwargs: {{}}}}}}}}
        second: {{$import: {M}._check_text_is_alive, kwargs: {{}}}}
""",
    )
    assert result.success, result.errors


_SHARED = "shared {{ ds }}"


def _shared_default_notifier(text=_SHARED):
    return _Notifier(text=text)


def test_import_templated_object_literals_do_not_carry_over_to_another_call(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"""\
- id: a
  uses: {OP}
  with:
    payload: {{$import: {M}._Notifier, kwargs: {{text: {{$import: {M}._SHARED}}}}}}
- id: b
  uses: {OP}
  with:
    payload: {{$import: {M}._shared_default_notifier, kwargs: {{}}}}
""",
    )
    assert result.success, result.errors
    assert result.dags[0].get_task("a").payload.text == LiteralValue(_SHARED)
    assert result.dags[0].get_task("b").payload.text == _SHARED  # The callee's own default renders.


@pytest.mark.parametrize(
    "arguments",
    [
        pytest.param("kwargs: {text: {$envsub: '${TPL}'}}", id="keyword"),
        pytest.param("args: ['#channel', {$envsub: '${TPL}'}]", id="positional"),
    ],
)
def test_import_envsub_argument_of_templated_object_stays_literal(mock_bundle, monkeypatch, arguments):
    monkeypatch.setenv("TPL", "env {{ ds }}")
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP}, with: {{payload: {{$import: {M}._Notifier, {arguments}}}}}}}",
    )
    assert result.success, result.errors
    assert result.dags[0].get_task("t").payload.text == LiteralValue("env {{ ds }}")


_COPIERS = {"deepcopy": copy.deepcopy, "strip": str.strip, "str": str}


def _copied_notifier(text, how):
    return _Notifier(text=_COPIERS[how](text))


@pytest.mark.parametrize("how", list(_COPIERS))
def test_import_t_copied_by_callee_still_renders(mock_bundle, how):
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._copied_notifier, kwargs: {{text: {{$t: '{{{{ ds }}}}'}}, how: {how}}}}}",
    )
    assert callback.text == "{{ ds }}"
    assert not isinstance(callback.text, LiteralValue)


@functools.cache
def _cached_notifier(text):
    return _Notifier(text=text)


def test_import_t_same_object_returned_twice_renders_both_times(mock_bundle):
    _cached_notifier.cache_clear()
    result = _import_one(
        mock_bundle,
        "\n".join(
            f"- {{id: {task_id}, uses: {OP}, with: {{payload: "
            f"{{$import: {M}._cached_notifier, kwargs: {{text: {{$t: '{{{{ ds }}}}'}}}}}}}}}}"
            for task_id in ("a", "b")
        ),
    )
    assert result.success, result.errors
    first, second = (result.dags[0].get_task(task_id).payload for task_id in ("a", "b"))
    assert first is second
    assert first.text == "{{ ds }}"


def _make_cyclic():
    value = {}
    value["self"] = value
    return value


def test_import_argument_that_holds_itself_is_accepted(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP}, with: {{payload: "
        f"{{$import: {M}._drop_text, kwargs: {{text: {{$import: {M}._make_cyclic, kwargs: {{}}}}}}}}}}}}",
    )
    assert result.success, result.errors


def test_import_templated_object_plain_result_is_not_marked(mock_bundle):
    result = _import_one(
        mock_bundle,
        f"- {{id: t, uses: {OP}, with: {{payload: {{$import: {M}._PlainPayload, kwargs: {{body: x}}}}}}}}",
    )
    assert result.success, result.errors
    assert result.dags[0].get_task("t").payload.body == "x"


def test_import_templated_object_nested_without_template_fields_accepted(mock_bundle):
    notifier = _build_callback(
        mock_bundle,
        f"{{$import: {M}._payload_notifier, kwargs: "
        f"{{payload: {{$import: {M}._PlainPayload, kwargs: {{body: x, template_fields: []}}}}}}}}",
    )
    assert notifier.payload.body == "x"


def test_import_t_anchor_shared_with_plain_value_stays_literal_there(mock_bundle):
    callback = _build_callback(
        mock_bundle,
        f"{{$import: {M}._Notifier, kwargs: {{channel: &a '{{{{ ds }}}}', text: {{$t: *a}}}}}}",
    )
    callback({"ds": "2024-01-01"})
    assert _Notifier.sent == [("{{ ds }}", "2024-01-01", ())]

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

import datetime
import io
import json
import pathlib
import re
import textwrap

import jsonschema
import pytest
import yaml

from airflow.sdk.importers import yaml_importer
from airflow.sdk.importers.yaml_importer import YamlDagParseError, parse_documents
from airflow.sdk.importers.yaml_importer.models import (
    DagDocument,
    ExpandPlaceholder,
    ExpandRef,
    Group,
    ImportRef,
    MappedArgRef,
    Task,
    TimetableSchedule,
    XComRef,
    is_marker_key,
)
from airflow.sdk.importers.yaml_importer.models._mapping import (
    ConcatRef,
    KwargsListSource,
    LiteralListSource,
    ZipRef,
)
from airflow.sdk.importers.yaml_importer.models._values import ConstRef, EnvsubRef, Literal, TemplateRef

SCHEMA_PATH = pathlib.Path(yaml_importer.__file__).with_name("schema.json")

HEAD = "2027-02-28"
HEAD_SCHEMA = f"https://airflow.apache.org/schemas/dag/{HEAD}.json"


def _one(body: str):
    return next(iter(parse_documents(f"$schema: {HEAD_SCHEMA}\ndag_id: d\n{textwrap.dedent(body)}")))


def _task(task_yaml: str):
    return _one("tasks:\n" + textwrap.indent(textwrap.dedent(task_yaml), "  ")).tasks[0]


def test_literal_by_default():
    t = _task("- {id: t, run: {region: 'eu', n: 5, flag: true}}")
    assert isinstance(t.run["region"], Literal)
    assert t.run["region"].root == "eu"
    assert t.run["n"].root == 5
    assert t.run["flag"].root is True


def test_date_and_datetime_literals():
    # Unquoted YAML dates/datetimes are valid literal values; a quoted one stays a string.
    t = _task("- {id: t, run: {d: 2026-01-01, dt: 2026-01-01T12:30:00, s: '2026-01-01'}}")
    assert t.run["d"].root == datetime.date(2026, 1, 1)
    assert t.run["dt"].root == datetime.datetime(2026, 1, 1, 12, 30)
    assert t.run["s"].root == "2026-01-01"


def test_xcom_short_long_and_keyed():
    doc = _one(
        "tasks:\n  - {id: up, run: {}}\n"
        "  - {id: t, uses: X, with: {a: {$x: up}, b: {$xcom: up}, c: {$x: up, key: rows}, d: {$xcom: up, key: rows}}}"
    )
    t = {x.id_: x for x in doc.tasks}["t"]
    assert isinstance(t.with_["a"], XComRef)
    assert t.with_["a"].target == "up"
    assert isinstance(t.with_["b"], XComRef)
    assert t.with_["b"].target == "up"
    assert t.with_["a"].key == "return_value"
    assert t.with_["b"].key == "return_value"
    for name in ("c", "d"):
        assert isinstance(t.with_[name], XComRef)
        assert t.with_[name].target == "up"
        assert t.with_[name].key == "rows"
    assert t.get_dependency_ids() == {"up"}


@pytest.mark.parametrize(
    ("value", "error"),
    [
        pytest.param({"$x": "up"}, None, id="default-key"),
        pytest.param({"$x": "up", "key": "return_value"}, None, id="explicit-return-value"),
        pytest.param({"$x": "up", "key": "rows"}, "non-return-value XCom", id="custom-key"),
    ],
)
def test_xcom_run_binding_by_key(value, error):
    result = XComRef.model_validate(value).get_run_binding_error()
    if error is None:
        assert result is None
    else:
        assert error in result


@pytest.mark.parametrize(
    ("value", "loc"),
    [
        pytest.param("{$x: 1}", r"\$x\.target", id="x"),
        pytest.param("{$xcom: 1}", r"\$x\.target", id="xcom"),
        pytest.param("{$t: [1]}", r"\$t\.source", id="t"),
        pytest.param("{$f: 1}", r"\$f\.path", id="f"),
    ],
)
def test_marker_operand_error_names_the_marker_once(value, loc):
    with pytest.raises(YamlDagParseError, match=rf"tasks\.0\.task\.with\.a\.{loc}\b"):
        _task(f"- {{id: t, uses: X, with: {{a: {value}}}}}")


def test_xcom_null_key_rejected():
    with pytest.raises(YamlDagParseError, match="valid string"):
        _task("- {id: t, uses: X, with: {a: {$x: up, key: null}}}")


@pytest.mark.parametrize(
    ("value", "fixed"),
    [
        pytest.param("{$x: {task: up, key: rows}}", "{$x: up, key: rows}", id="x-keyed"),
        pytest.param("{$xcom: {task: up, key: rows}}", "{$xcom: up, key: rows}", id="xcom-keyed"),
        pytest.param("{$x: {task: up}}", "{$x: up}", id="x-task-only"),
    ],
)
def test_xcom_nested_object_form_rejected_at_head(value, fixed):
    with pytest.raises(YamlDagParseError, match=re.escape(f"write {fixed}")):
        _task(f"- {{id: t, uses: X, with: {{a: {value}}}}}")


@pytest.mark.parametrize("version", ["2027-02-28", "2026-10-30"])
def test_xcom_nested_object_form_with_unknown_key_gets_no_suggestion(version):
    text = textwrap.dedent(f"""\
        $schema: https://airflow.apache.org/schemas/dag/{version}.json
        dag_id: d
        tasks:
          - {{id: up, run: {{}}}}
          - {{id: t, uses: X, with: {{a: {{$x: {{task: up, kye: rows}}}}}}}}
    """)
    with pytest.raises(YamlDagParseError) as ctx:
        list(parse_documents(text))
    assert "goes beside" not in str(ctx.value)
    assert "valid string" in str(ctx.value)


def test_xcom_nested_object_form_migrated_from_2026_10_30():
    text = textwrap.dedent("""\
        $schema: https://airflow.apache.org/schemas/dag/2026-10-30.json
        dag_id: d
        tasks:
          - {id: up, run: {}}
          - {id: t, uses: X, with: {a: {$x: {task: up, key: rows}}, b: {$xcom: {task: up}}}}
    """)
    (doc,) = parse_documents(text)
    t = doc.tasks[1]
    assert (t.with_["a"].target, t.with_["a"].key) == ("up", "rows")
    assert (t.with_["b"].target, t.with_["b"].key) == ("up", "return_value")


@pytest.mark.parametrize(
    "body",
    [
        pytest.param("tasks:\n  - {id: t, uses: X, with: {a: {$import: m.f}}}", id="with"),
        pytest.param("tasks:\n  - {id: t, uses: X, with: {a: [{b: {$import: m.f}}]}}", id="nested"),
        pytest.param("tasks:\n  - {id: t, uses: X, on_retry_callback: {$import: m.f}}", id="task-callback"),
        pytest.param("tasks:\n  - {id: t, uses: X, outlets: [{$import: m.f}]}", id="outlets"),
        pytest.param("on_failure_callback: {$import: m.f}\ntasks:\n  - {id: t, uses: X}", id="dag-callback"),
        pytest.param(
            "templates:\n  b: {with: {a: {$import: m.f}}}\ntasks:\n  - {id: t, uses: X, extends: [b]}",
            id="template-with",
        ),
        pytest.param(
            "templates:\n  b: {on_retry_callback: {$import: m.f}}\ntasks:\n  - {id: t, uses: X, extends: [b]}",
            id="template-callback",
        ),
    ],
)
def test_import_marker_rejected_before_2027_02_28(body):
    text = f"$schema: https://airflow.apache.org/schemas/dag/2026-10-30.json\ndag_id: d\n{body}\n"
    with pytest.raises(
        YamlDagParseError, match=re.escape("$import needs $schema version 2027-02-28 or later")
    ):
        list(parse_documents(text))


@pytest.mark.parametrize(
    ("body", "get_value"),
    [
        pytest.param(
            "params: {p: {$import: m.f}}\ntasks: []",
            lambda doc: doc.model_extra["params"]["p"],
            id="params",
        ),
        pytest.param(
            "tasks:\n  - {id: t, uses: X, executor_config: {a: {$import: m.f}}}",
            lambda doc: doc.tasks[0].model_extra["executor_config"]["a"],
            id="executor-config",
        ),
        pytest.param(
            "schedule: {uses: m.T, with: {a: {$import: m.f}}}\ntasks: []",
            lambda doc: doc.schedule.with_["a"],
            id="timetable-with",
        ),
    ],
)
def test_import_marker_key_is_literal_elsewhere_before_2027_02_28(body, get_value):
    text = f"$schema: https://airflow.apache.org/schemas/dag/2026-10-30.json\ndag_id: d\n{body}\n"
    (doc,) = parse_documents(text)
    assert get_value(doc) == {"$import": "m.f"}


def test_const_import_marker_accepted_before_2027_02_28():
    text = textwrap.dedent("""\
        $schema: https://airflow.apache.org/schemas/dag/2026-10-30.json
        dag_id: d
        tasks:
          - {id: t, uses: X, with: {a: {$const: {$import: m.f}}}}
    """)
    (doc,) = parse_documents(text)
    assert doc.tasks[0].with_["a"].value == {"$import": "m.f"}


@pytest.mark.parametrize(
    ("value", "message"),
    [
        pytest.param(
            "{$x: up, nope: 1}", r"'nope' is not an option of \$x; expected one of \['key'\]", id="x"
        ),
        pytest.param(
            "{$xcom: up, nope: 1}", r"'nope' is not an option of \$xcom; expected one of \['key'\]", id="xcom"
        ),
        pytest.param("{$t: x, key: k}", r"'key' is not an option of \$t; it takes no options", id="t"),
        pytest.param("{$f: x.sql, key: k}", r"'key' is not an option of \$f; it takes no options", id="f"),
        pytest.param(
            "{$const: 1, key: k}", r"'key' is not an option of \$const; it takes no options", id="const"
        ),
    ],
)
def test_unknown_marker_option_rejected(value, message):
    with pytest.raises(YamlDagParseError, match=message):
        _task(f"- {{id: t, uses: X, with: {{a: {value}}}}}")


def test_marker_option_error_needs_the_marker_key():
    with pytest.raises(YamlDagParseError) as ctx:
        _task("- {id: t, uses: X, with: {a: {$t: {path: q.sql}}}}")
    assert "not an option of" not in str(ctx.value)
    assert "Field required" in str(ctx.value)


@pytest.mark.parametrize("value", ["{$x: up, $xcom: up}", "{$x: up, $t: x}", "{$x: up, $weird: 1}"])
def test_two_dollar_keys_rejected(value):
    with pytest.raises(YamlDagParseError, match=r"may carry only one '\$' marker"):
        _task(f"- {{id: t, uses: X, with: {{a: {value}}}}}")


def test_const_keeps_marker_with_options_literal():
    t = _task("- {id: t, uses: X, with: {a: {$const: {$x: up, key: rows}}}}")
    assert isinstance(t.with_["a"], ConstRef)
    assert t.with_["a"].value == {"$x": "up", "key": "rows"}
    assert t.get_dependency_ids() == set()


def test_template_marker():
    t = _task("- {id: t, uses: X, with: {k: {$t: 'v-{{ ds }}'}, k2: {$template: 'x'}}}")
    assert isinstance(t.with_["k"], TemplateRef)
    assert "{{ ds }}" in t.with_["k"].source
    assert isinstance(t.with_["k2"], TemplateRef)


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("{$f: {$t: '{{ ds }}.sql'}}", id="short"),
        pytest.param("{$file: {$template: '{{ ds }}.sql'}}", id="long"),
        pytest.param("{$t: {$f: {$t: '{{ ds }}.sql'}}}", id="inside-template"),
    ],
)
def test_templated_filename_rejected(value):
    with pytest.raises(YamlDagParseError, match="templated filename"):
        _task(f"- {{id: t, uses: X, with: {{sql: {value}}}}}")


def test_const_is_verbatim_not_recursed():
    t = _task("- {id: t, run: {a: {$const: {$x: not-a-ref}}}}")
    assert isinstance(t.run["a"], ConstRef)
    assert t.run["a"].value == {"$x": "not-a-ref"}  # inner marker NOT interpreted


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("{$xcomm: up}", id="unknown-marker-typo"),
        pytest.param("{$tempalte: x}", id="unknown-template-typo"),  # codespell:ignore tempalte
        pytest.param("{cfg: {$weird: 1}}", id="dollar-key-nested-in-literal"),
    ],
)
def test_reserved_dollar_keys_rejected(value):
    # A '$'-prefixed key that is not a recognised sole-key marker is rejected, not silently literal.
    with pytest.raises(YamlDagParseError, match="reserved"):
        _task(f"- {{id: t, run: {{a: {value}}}}}")


def test_nested_marker_inside_literal_resolved():
    t = _task("- {id: t, uses: X, with: {cfg: {url: {$t: '{{ ds }}'}, n: 1}}}")
    inner = t.with_["cfg"].root
    assert isinstance(inner["url"], TemplateRef)
    assert inner["n"].root == 1


def test_operator_discrimination():
    op = _task("- {id: t, uses: a.b.C, with: {x: 1}}")
    assert isinstance(op, Task)
    assert op.uses == "a.b.C"
    assert op.run is None


def test_code_discrimination():
    code = _task("- {id: t, run: {}}")
    assert isinstance(code, Task)
    assert code.run == {}
    assert code.uses is None


def test_no_body_is_allowed():
    t = _task("- {id: t}")
    assert t.uses is None
    assert t.run is None


def test_both_bodies_is_error():
    with pytest.raises(YamlDagParseError, match="may not set both 'uses' and 'run'"):
        _task("- {id: t, uses: X, run: {}}")


@pytest.mark.parametrize(
    "task",
    [
        pytest.param("{id: t, uses: null}", id="uses-null"),
        pytest.param("{id: t, run: null}", id="run-null"),
        pytest.param("{id: t, uses: null, run: null}", id="both-null"),
        pytest.param("{id: t, uses: X, run: null}", id="uses-with-run-null"),
    ],
)
def test_null_body_is_allowed(task):
    # An explicit null body means "no body" (like omission), so a generator may emit it.
    t = _task(f"- {task}")
    assert t.run is None


def test_empty_uses_is_rejected():
    # An empty string is not a valid import path; null is the way to say "no body".
    with pytest.raises(YamlDagParseError, match="at least 1 character"):
        _task('- {id: t, uses: ""}')


@pytest.mark.parametrize(
    "doc",
    [
        pytest.param("dag_id: ''\ntasks: []", id="dag-id"),
        pytest.param("dag_id: d\ntasks:\n  - {id: '', run: {}}", id="task-id"),
        pytest.param("dag_id: d\nschedule: {uses: '', with: {}}\ntasks: []", id="timetable-uses"),
    ],
)
def test_empty_identifiers_rejected(doc):
    # Identifiers must be non-empty here; Airflow's validate_key enforces the full
    # charset/length rules later, when the importer builds the Dag.
    with pytest.raises(YamlDagParseError, match="at least 1 character"):
        list(parse_documents(f"$schema: {HEAD_SCHEMA}\n{doc}"))


def test_python_field_names_not_accepted_as_aliases():
    with pytest.raises(YamlDagParseError):
        _one("tasks:\n  - {id_: t, run: {}}")  # 'id_' is not 'id' -> id missing
    t = _task("- {id: t, uses: X, with_: {k: 1}}")
    assert t.with_ == {}  # 'with_' did not populate the 'with' field
    assert t.model_extra.get("with_") == {"k": 1}  # it is just a pass-through extra


def test_default_args_rejected():
    with pytest.raises(YamlDagParseError, match="default_args"):
        _one("default_args: {retries: 1}\ntasks: []")


@pytest.mark.parametrize("version", ["2027-02-28", "2026-10-30"])
def test_template_searchpath_rejected(version):
    text = f"$schema: https://airflow.apache.org/schemas/dag/{version}.json\ndag_id: d\ntemplate_searchpath: sql\n"
    with pytest.raises(YamlDagParseError, match="template_searchpath is not supported"):
        next(iter(parse_documents(text)))


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("my_pkg.cb", id="string"),
        pytest.param("[{$import: my_pkg.cb}, my_pkg.cb]", id="list-item"),
        pytest.param("{f: my_pkg.cb}", id="mapping"),
        pytest.param("{$x: up}", id="other-marker"),
    ],
)
def test_python_object_key_must_be_import(value):
    with pytest.raises(
        YamlDagParseError, match=r"'on_failure_callback' takes an \$import, or a list of \$import"
    ):
        _one(f"on_failure_callback: {value}\ntasks: []")
    for key in ("on_success_callback", "inlets", "outlets"):
        with pytest.raises(YamlDagParseError, match=rf"'{key}' takes an \$import, or a list of \$import"):
            _task(f"- {{id: t, uses: X, {key}: {value}}}")


def test_callback_forms():
    doc = _one(
        """\
        on_failure_callback: {$import: my_pkg.cb}
        on_success_callback: [{$import: my_pkg.cb}, {$import: my_pkg.Notifier, kwargs: {text: hi}}]
        tasks:
          - {id: t, uses: X, on_retry_callback: {$import: my_pkg.cb}, on_failure_callback: null}
        """
    )
    assert doc.on_failure_callback == ImportRef.model_validate({"$import": "my_pkg.cb"})
    assert [ref.import_path for ref in doc.on_success_callback] == ["my_pkg.cb", "my_pkg.Notifier"]
    assert doc.tasks[0].on_retry_callback.import_path == "my_pkg.cb"
    assert doc.tasks[0].on_failure_callback is None
    assert not doc.model_extra
    assert not doc.tasks[0].model_extra


def test_inlets_outlets_forms():
    t = _task("- {id: t, uses: X, inlets: {$import: my_pkg.a}, outlets: [{$import: my_pkg.b, args: []}]}")
    assert t.inlets.import_path == "my_pkg.a"
    assert [ref.import_path for ref in t.outlets] == ["my_pkg.b"]
    assert not t.model_extra


@pytest.mark.parametrize(
    "source",
    [
        pytest.param("tasks:\n  - {id: t, run: {}, on_retry_callback: {$import: a.f}}", id="callback"),
        pytest.param("tasks:\n  - {id: t, run: {}, outlets: [{$import: a.f}]}", id="outlets"),
        pytest.param(
            "templates: {base: {on_failure_callback: [{$import: a.f}]}}\n"
            "tasks:\n  - {id: t, extends: base, run: {}}",
            id="template-callback",
        ),
        pytest.param(
            "templates: {base: {inlets: {$import: a.f}}}\ntasks:\n  - {id: t, extends: base, run: {}}",
            id="template-inlets",
        ),
    ],
)
def test_run_task_python_objects_rejected(source):
    with pytest.raises(YamlDagParseError, match=r"cannot be set on a 'run:' task yet"):
        _one(source)


def test_run_task_python_objects_rejected_lists_keys_sorted():
    with pytest.raises(
        YamlDagParseError, match=r"task 't': \['on_retry_callback', 'outlets'\] cannot be set"
    ):
        _task("- {id: t, run: {}, outlets: {$import: a.f}, on_retry_callback: {$import: a.f}}")


def test_run_task_python_objects_cleared_by_null():
    doc = _one(
        "templates: {base: {on_failure_callback: {$import: a.f}, outlets: [{$import: a.g}]}}\n"
        "tasks:\n  - {id: t, extends: base, run: {}, on_failure_callback: null, outlets: null}"
    )
    assert doc.tasks[0].on_failure_callback is None
    assert doc.tasks[0].outlets is None


def test_extends_merges_shallow_task_wins():
    doc = _one(
        """
        templates:
          retryable: {retries: 2, retry_delay: '5m'}
          load:
            extends: [retryable]
            uses: a.b.S3ToRedshiftOperator
            with: {schema: public, conn_id: warehouse}
        tasks:
          - id: t
            extends: [load]
            with: {table: sales, conn_id: override}
        """
    )
    t = doc.tasks[0]
    assert isinstance(t, Task)
    assert t.uses.endswith("S3ToRedshiftOperator")
    assert t.model_extra["retries"] == 2  # from retryable
    assert isinstance(t.with_["schema"], Literal)  # inherited
    assert t.with_["table"].root == "sales"  # own
    assert t.with_["conn_id"].root == "override"  # one-level with-merge, task wins


def test_unknown_template_errors():
    with pytest.raises(YamlDagParseError, match="unknown template"):
        _one("tasks:\n  - {id: t, extends: [ghost], run: {}}")


def test_template_cycle_errors():
    with pytest.raises(YamlDagParseError, match="cycle"):
        _one("templates: {a: {extends: [b]}, b: {extends: [a]}}\ntasks: [{id: t, extends: [a], run: {}}]")


@pytest.mark.parametrize(
    "body",
    [
        pytest.param("tasks:\n  - {id: t, run: {}, extends: [[base]]}", id="task-extends-nested-list"),
        pytest.param("tasks:\n  - {id: t, run: {}, extends: [{base: 1}]}", id="task-extends-dict-element"),
        pytest.param("tasks:\n  - {id: t, run: {}, extends: 1}", id="task-extends-non-string"),
    ],
)
def test_task_extends_must_be_a_name_or_list_of_names(body):
    # A non-string entry (or a non-string/non-list value) is a parse error, not a TypeError.
    with pytest.raises(YamlDagParseError, match="extends"):
        _one(body)


def test_template_extends_must_be_a_name_or_list_of_names():
    with pytest.raises(YamlDagParseError, match="extends"):
        _one(
            "templates: {base: {retries: 1}, child: {extends: [[base]]}}\ntasks: [{id: t, extends: [child], run: {}}]"
        )


def test_extends_accepts_a_bare_string():
    # `extends: base` is shorthand for `extends: [base]`, at both task and template level.
    doc = _one(
        "templates:\n  gp: {retries: 3}\n  base: {extends: gp}\ntasks:\n  - {id: t, extends: base, uses: X}"
    )
    assert doc.tasks[0].model_extra["retries"] == 3  # merged gp -> base -> task


def test_unknown_needs_rejected():
    with pytest.raises(YamlDagParseError, match="unknown task"):
        _one("tasks:\n  - {id: t, run: {}, needs: [ghost]}")


@pytest.mark.parametrize(
    "task",
    [
        pytest.param("{id: t, run: {e: {$x: ghost}}}", id="run-top-level"),
        pytest.param("{id: t, uses: X, with: {e: [{$x: ghost}]}}", id="with-in-list"),
        pytest.param("{id: t, uses: X, with: {e: {nested: {$x: ghost}}}}", id="with-nested-dict"),
        pytest.param("{id: t, uses: X, with: {a: {$x: ghost}}}", id="with-on-operator"),
    ],
)
def test_unknown_xcom_target_rejected(task):
    # XCom refs must be found at any depth inside with/run (the list and nested-dict branches too).
    with pytest.raises(YamlDagParseError, match="unknown task"):
        _one(f"tasks:\n  - {task}")


def test_duplicate_task_ids_rejected():
    with pytest.raises(YamlDagParseError, match="duplicate task or group id"):
        _one("tasks:\n  - {id: a, run: {}}\n  - {id: a, uses: x.Y}")


@pytest.mark.parametrize(
    "body",
    [
        pytest.param("tasks:\n  - {id: a, run: {}, needs: [a]}", id="self-needs"),
        pytest.param("tasks:\n  - {id: a, run: {x: {$x: a}}}", id="self-xcom"),
    ],
)
def test_self_dependency_rejected(body):
    with pytest.raises(YamlDagParseError, match="depends on itself"):
        _one(body)


def test_schedule_forms():
    assert _one("schedule: '0 3 * * *'\ntasks: []").schedule == "0 3 * * *"
    assert _one("schedule: null\ntasks: []").schedule is None
    tt = _one("schedule: {uses: a.b.MyTimetable, with: {n: 1}}\ntasks: []").schedule
    assert isinstance(tt, TimetableSchedule)
    assert tt.uses.endswith("MyTimetable")


def test_extra_top_level_keys_pass_through():
    # Unknown top-level keys are Dag-level arguments: accepted and surfaced via pydantic extras.
    doc = _one("catchup: false\nmax_active_runs: 3\ntags: [etl]\ntasks: []")
    assert doc.model_extra == {"catchup": False, "max_active_runs": 3, "tags": ["etl"]}


def test_schema_required():
    with pytest.raises(YamlDagParseError, match=r"\$schema"):
        list(parse_documents("dag_id: d\ntasks: []"))


@pytest.mark.parametrize(
    "schema_value",
    [
        pytest.param("null", id="null"),
        pytest.param('""', id="empty-string"),
        pytest.param("false", id="false"),
        pytest.param("123", id="int"),
        pytest.param("[a, b]", id="list"),
    ],
)
def test_schema_must_be_a_non_empty_string(schema_value):
    # A present-but-falsy or wrong-typed $schema is reported as such, not as "missing".
    with pytest.raises(YamlDagParseError, match="must be a non-empty string"):
        list(parse_documents(f"$schema: {schema_value}\ndag_id: d\ntasks: []"))


@pytest.mark.parametrize(
    "body",
    [
        pytest.param("tasks: []\ntasks: []", id="dup-tasks-top-level"),
        pytest.param("tasks:\n  - {id: a, uses: X, with: {x: 1}, with: {y: 2}}", id="dup-with-on-task"),
        pytest.param("tasks:\n  - {id: a, run: {}, needs: [b], needs: [c]}", id="dup-needs-on-task"),
    ],
)
def test_duplicate_keys_rejected(body):
    # PyYAML keeps the last value for a repeated key; a hand-edited format should reject it instead
    # of silently dropping the first. The loader raises a ConstructorError (a YAMLError).
    with pytest.raises(YamlDagParseError, match="duplicate key"):
        _one(body)


def test_yaml_merge_keys_supported():
    # ``<<`` merge keys resolve via flatten_mapping; the duplicate-key loader must skip the merge
    # tag rather than choke on it. Explicit keys still win over merged ones, and genuine duplicate
    # explicit keys are still rejected (covered by test_duplicate_keys_rejected).
    t = _task(
        """
        - id: a
          run:
            <<: &defaults {retries: 2, region: eu}
            region: us
        """
    )
    assert t.run["retries"].root == 2  # pulled in from the merge source
    assert t.run["region"].root == "us"  # explicit key overrides the merged value


@pytest.mark.parametrize(
    "date",
    [
        pytest.param("2099-01-01", id="newer-than-head"),
        pytest.param("2000-01-01", id="older-than-oldest"),
    ],
)
def test_unknown_schema_version_is_rejected(date):
    url = f"https://airflow.apache.org/schemas/dag/{date}.json"
    with pytest.raises(YamlDagParseError, match="not valid"):
        list(parse_documents(f"$schema: {url}\ndag_id: d\ntasks: []"))


@pytest.mark.parametrize(
    "schema_value",
    [
        pytest.param("nonsense", id="junk"),
        pytest.param("http://airflow.apache.org/schemas/dag/2026-10-30.json", id="wrong-scheme"),
        pytest.param("https://airflow.apache.org/schemas/dag/2026-10-30", id="missing-json"),
        pytest.param("'2026-10-30'", id="quoted-date"),
    ],
)
def test_non_canonical_schema_url_is_rejected(schema_value):
    # A non-canonical $schema names the value written and the expected form, not "version None".
    with pytest.raises(YamlDagParseError, match="is not a canonical schema URL"):
        list(parse_documents(f"$schema: {schema_value}\ndag_id: d\ntasks: []"))


def test_accepts_a_file_like_stream():
    stream = io.StringIO(f"$schema: {HEAD_SCHEMA}\ndag_id: d\ntasks: [{{id: t, run: {{}}}}]")
    docs = list(parse_documents(stream))
    assert [d.dag_id for d in docs] == ["d"]


def test_parse_is_lazy_errors_surface_on_iteration():
    # Building the iterator does not parse; the error only surfaces when consumed.
    gen = parse_documents("dag_id: d\ntasks: []")  # missing $schema
    with pytest.raises(YamlDagParseError, match=r"\$schema"):
        next(iter(gen))


def test_multiple_documents():
    docs = parse_documents(
        f"$schema: {HEAD_SCHEMA}\ndag_id: a\ntasks: []\n---\n$schema: {HEAD_SCHEMA}\ndag_id: b\ntasks: []\n"
    )
    assert [d.dag_id for d in docs] == ["a", "b"]


def test_non_mapping_document_rejected():
    with pytest.raises(YamlDagParseError, match="must be a mapping"):
        list(parse_documents("- a\n- b"))


def test_invalid_yaml_rejected():
    with pytest.raises(YamlDagParseError, match="invalid YAML"):
        list(parse_documents("key: [unclosed"))


def test_error_label_points_at_offending_document():
    # A failure in a later document of a multi-doc stream is labelled with its position.
    good = f"$schema: {HEAD_SCHEMA}\ndag_id: a\ntasks: []"
    bad = "dag_id: b\ntasks: []"  # missing $schema -> fails, and it is doc index 1
    with pytest.raises(YamlDagParseError, match=r"\[doc 1\]"):
        list(parse_documents(f"{good}\n---\n{bad}"))


def test_model_json_schema_describes_markers():
    # The models are the schema source of truth (the prek dump script decorates + snapshots
    # them). Assert the generated schema shape here; the snapshot itself is enforced by the
    # generate-yaml-importer-schema-snapshot prek hook.
    sch = DagDocument.model_json_schema(by_alias=True)
    assert set(sch["properties"]) >= {"$schema", "dag_id", "schedule", "tasks", "templates"}
    assert {"XComRef", "TemplateRef", "ConstRef", "Task"} <= set(sch["$defs"])


def test_parses_example_fixture():
    fixture = pathlib.Path(__file__).parent / "example_dag.yaml"
    with fixture.open(encoding="utf-8") as fh:
        docs = list(parse_documents(fh, source=str(fixture)))
    assert [d.dag_id for d in docs] == ["retail_daily_sales", "events_pipeline"]

    d1 = {t.id_: t for t in docs[0].tasks}
    load = d1["load_sales"]
    assert isinstance(load, Task)
    assert load.uses.endswith("S3ToRedshiftOperator")
    assert load.model_extra["retries"] == 2  # via redshift_load -> retryable
    assert isinstance(load.with_["schema"], TemplateRef)  # inherited $t
    assert isinstance(load.with_["s3_key"], TemplateRef)  # own $t
    assert load.needs == ["wait_for_export"]
    assert docs[0].model_extra["catchup"] is False

    d2 = {t.id_: t for t in docs[1].tasks}
    assert isinstance(d2["extract"], Task)
    assert d2["extract"].run == {}
    assert d2["extract"].queue == "extract-workers"
    assert isinstance(d2["transform"].run["events"], XComRef)  # {$x: extract} edge
    assert d2["load"].needs == ["transform"]


def test_example_fixture_conforms_to_published_schema():
    validator = jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text()))
    fixture = pathlib.Path(__file__).parent / "example_dag.yaml"
    documents = [d for d in yaml.safe_load_all(fixture.read_text()) if d]
    assert documents
    for document in documents:
        assert list(validator.iter_errors(document)) == []


@pytest.mark.parametrize(
    "bad_task",
    [
        pytest.param({"id": "t", "uses": "a.b.C", "run": {}}, id="both-bodies"),
        pytest.param({"id": "t", "uses": ""}, id="empty-uses"),
        pytest.param({"id": "t", "run": {"day": {"$t": "x"}}}, id="template-in-run"),
        pytest.param({"id": "t", "run": {"day": {"$import": "a.f"}}}, id="import-in-run"),
        pytest.param({"id": "t", "on_failure_callback": "a.f"}, id="callback-string"),
        pytest.param({"id": "t", "outlets": ["a.f"]}, id="outlets-string"),
        pytest.param(
            {"id": "t", "uses": "X", "with": {"a": {"$import": "a.f", "x": 1}}}, id="import-unknown-option"
        ),
    ],
)
def test_published_schema_rejects_invalid_tasks(bad_task):
    validator = jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text()))
    document = {"$schema": HEAD_SCHEMA, "dag_id": "d", "tasks": [bad_task]}
    assert list(validator.iter_errors(document))


@pytest.mark.parametrize(
    "task",
    [
        pytest.param({"id": "t"}, id="no-body"),
        pytest.param({"id": "t", "uses": None}, id="uses-null"),
        pytest.param({"id": "t", "run": None}, id="run-null"),
        pytest.param({"id": "t", "uses": "a.b.C", "run": None}, id="uses-with-run-null"),
    ],
)
def test_published_schema_accepts_null_and_empty_bodies(task):
    validator = jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text()))
    document = {"$schema": HEAD_SCHEMA, "dag_id": "d", "tasks": [task]}
    assert list(validator.iter_errors(document)) == []


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(
            "tasks:\n  - {id: up, run: {}}\n  - {id: t, run: {a: {$x: up}}}",
            id="xcom-short",
        ),
        pytest.param(
            "tasks:\n  - {id: up, run: {}}\n  - {id: t, run: {a: {$xcom: up}}}",
            id="xcom-long",
        ),
        pytest.param(
            "tasks:\n  - {id: up, run: {}}\n  - {id: t, uses: X, with: {a: {$x: up, key: rows}}}",
            id="xcom-keyed",
        ),
        pytest.param(
            "tasks:\n  - {id: t, run: {a: {$const: {$x: literal}}}}",
            id="const-around-dollar",
        ),
        pytest.param(
            "tasks:\n  - {id: t, uses: X, with: {k: {$t: 'v-{{ ds }}'}}}",
            id="template",
        ),
        pytest.param(
            "tasks:\n  - {id: t, uses: X, with: {k: {$f: 'reports/daily.sql'}}}",
            id="file",
        ),
        pytest.param(
            "tasks:\n  - {id: t, uses: X, with: {k: {$t: {$f: 'reports/daily.sql'}}}}",
            id="template-file",
        ),
        pytest.param(
            "templates: {base: {run: {r: 1}}}\ntasks:\n  - {id: t, extends: base}",
            id="extends-bare",
        ),
        pytest.param(
            "tasks:\n  - {id: t, run: {a: {}}}",
            id="empty-dict-value",
        ),
        pytest.param(
            "tasks:\n  - {id: t, run: {s: x, n: 5, f: 1.5, b: true, z: null}}",
            id="scalars",
        ),
        pytest.param(
            "tasks:\n  - {id: t, run: {p: {$expand: [a, b]}, q: {$expand: [1, 2]}}}",
            id="expand-literal-list",
        ),
        pytest.param(
            "tasks:\n  - {id: up, run: {}}\n  - {id: t, uses: X, with: {p: {$expand: {$x: up}}}}",
            id="expand-xcom",
        ),
        pytest.param(
            "tasks:\n  - {id: a, run: {}}\n  - {id: b, run: {}}\n"
            "  - {id: t, run: {p: {$expand: {$zip: [{$x: a}, {$concat: [{$x: b}, {$x: a}]}], default: null}}}}",
            id="expand-zip-concat",
        ),
        pytest.param(
            "tasks:\n  - {id: up, run: {}}\n"
            "  - {id: t, run: {p: {$: expand}, b: raw, s: {$: expand, default: 0}, $expand: {$x: up}}}",
            id="expand-kwargs-run",
        ),
        pytest.param(
            "tasks:\n  - {id: up, run: {}}\n  - {id: t, uses: X, with: {b: raw, $expand: [{p: a}, {$x: up}]}}",
            id="expand-kwargs-uses",
        ),
        pytest.param(
            "tasks:\n  - {id: up, run: {}}\n  - {id: t, uses: X, with: {$expand: [{p: {$x: up}, q: 1}]}}",
            id="expand-kwargs-marker-in-row",
        ),
        pytest.param(
            "tasks:\n  - {id: t, uses: X, with: {a: {$import: a.f}, b: {$import: {$import: a.f, args: []}, "
            "kwargs: {x: [1, {$const: {$x: 1}}, {$f: q.sql}, {$import: a.g}]}}}}",
            id="import",
        ),
        pytest.param(
            "on_failure_callback: {$import: a.f}\non_success_callback: [{$import: a.f}]\n"
            "tasks:\n  - {id: t, uses: X, on_retry_callback: {$import: a.f, kwargs: {x: 1}}, "
            "on_failure_callback: null, inlets: {$import: a.g}, outlets: [{$import: a.g, args: []}]}",
            id="python-object-keys",
        ),
        pytest.param(
            "templates: {sig: {run: {p: {$: expand}, b: raw}}}\ntasks:\n  - {id: up, run: {}}\n"
            "  - {id: t, extends: sig, run: {$expand: {$x: up}}}\n  - {id: u, extends: sig, run: {p: x}}",
            id="expand-placeholder-template",
        ),
        pytest.param(
            "tasks:\n  - {id: t, uses: X, with: {a: {$envsub: '${NO:-x}'}, b: [{$envsub: '${NO:-x}'}], "
            "c: {$t: {$envsub: '${NO:-x}'}}, d: {$f: {$envsub: '${NO:-x}'}}, "
            "e: {$import: {$envsub: '${NO:-x}'}, args: [{$envsub: '${NO:-x}'}]}, "
            "f: {$expand: [{$envsub: '${NO:-x}'}]}}}\n"
            "  - {id: u, run: {a: {$envsub: '${NO:-x}'}, b: {$x: {$envsub: '${NO:-t}'}}}}",
            id="envsub",
        ),
        pytest.param(
            "schedule: {$envsub: '${NO:-@daily}'}\ndoc_md: {$envsub: '${NO:-x}'}\ntemplates: {tp: {}}\n"
            "tasks:\n  - {id: {$envsub: '${NO:-a}'}, uses: {$envsub: '${NO:-X}'}, extends: {$const: tp}}\n"
            "  - {id: {$const: b}, uses: {$const: X}, needs: [{$envsub: '${NO:-a}'}], "
            "extends: [{$envsub: '${NO:-tp}'}]}",
            id="envsub-document-strings",
        ),
        pytest.param(
            "schedule: {uses: {$envsub: '${NO:-T}'}, with: {a: {$envsub: '${NO:-x}'}}}\n"
            "doc_md: {$const: x}\ntags: [{$envsub: '${NO:-x}'}]\ntasks: []",
            id="envsub-timetable",
        ),
        pytest.param(
            "templates: {tp: {tooltip: x}}\ntasks:\n  - id: a\n"
            "  - {group: {$envsub: '${NO:-g}'}, extends: {$envsub: '${NO:-tp}'}, needs: [{$envsub: '${NO:-a}'}], "
            "tooltip: {$envsub: '${NO:-x}'}, group_display_name: {$const: x}, doc_md: {$envsub: '${NO:-x}'}, "
            "ui_color: {$envsub: '${NO:-red}'}, ui_fgcolor: {$const: red}, "
            "prefix_group_id: {$envsub: '${NO:-false}'}, with: {n: {$envsub: '${NO:-x}'}}, tasks: [{id: b}]}\n"
            "  - {group: {$const: h}, prefix_group_id: {$const: true}, doc_md: {$const: x}, tasks: [{id: b}]}",
            id="envsub-group",
        ),
    ],
)
def test_valid_shapes_round_trip(body):
    text = f"$schema: {HEAD_SCHEMA}\ndag_id: d\n{textwrap.dedent(body)}"
    assert list(parse_documents(text))  # the parser accepts it
    validator = jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text()))
    for document in (d for d in yaml.safe_load_all(text) if d):
        assert list(validator.iter_errors(document)) == []  # the published schema agrees


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("{$xcomm: up}", id="unknown-marker-typo"),
        pytest.param("{$tempalte: x}", id="unknown-template-typo"),  # codespell:ignore tempalte
        pytest.param("{cfg: {$weird: 1}}", id="dollar-key-nested"),
        pytest.param("{$x: up, $xcom: up}", id="two-marker-keys"),
        pytest.param("{$x: up, nope: 1}", id="xcom-unknown-option"),
        pytest.param("{$t: x, key: k}", id="template-unknown-option"),
        pytest.param("{$x: {task: up, key: rows}}", id="xcom-removed-object-form"),
        pytest.param("{$f: {$t: 'q-{{ ds }}.sql'}}", id="templated-filename-reserved"),
        pytest.param("{$t: {$f: {$t: x}}}", id="templated-filename-nested-reserved"),
        pytest.param("{$expand: 1}", id="expand-scalar"),
        pytest.param("{$expand: [1], nope: 1}", id="expand-unknown-option"),
        pytest.param("{$zip: [{$x: up}]}", id="zip-outside-expand"),
        pytest.param("{$concat: [{$x: up}]}", id="concat-outside-expand"),
        pytest.param("{$expand: {$zip: [[1]]}}", id="zip-literal-item"),
        pytest.param("{$expand: {$map: {$x: up}, apply: f}}", id="map"),
        pytest.param("{$: other}", id="unknown-keyword"),
        pytest.param("{cfg: {$expand: [1]}}", id="expand-nested"),
        pytest.param("[{$: expand}]", id="placeholder-nested"),
        pytest.param("{$envsub: 1}", id="envsub-not-a-string"),
        pytest.param("{$envsub: '${NO:-x}', default: y}", id="envsub-option"),
        pytest.param("{$envsub: {$const: '${NO:-x}'}}", id="envsub-nested-marker"),
        pytest.param("{$expand: {$envsub: '${NO:-x}'}}", id="envsub-as-source"),
    ],
)
def test_invalid_shapes_rejected_by_both(value):
    text = f"$schema: {HEAD_SCHEMA}\ndag_id: d\ntasks:\n  - {{id: t, run: {{a: {value}}}}}"
    with pytest.raises(YamlDagParseError):
        list(parse_documents(text))  # the parser rejects it
    validator = jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text()))
    assert list(validator.iter_errors(yaml.safe_load(text)))  # the published schema agrees


def test_expand_sources():
    t = _one(
        """
        tasks:
          - {id: a, run: {}}
          - {id: b, run: {}}
          - id: t
            run:
              lit: {$expand: [x, y]}
              ref: {$expand: {$x: a}}
              zipped: {$expand: {$zip: [{$x: a}, {$concat: [{$x: b}]}], default: null}}
              shortest: {$expand: {$zip: [{$x: a}, {$x: b}]}}
        """
    ).tasks[2]
    assert isinstance(t.run["lit"], ExpandRef)
    assert isinstance(t.run["lit"].source, LiteralListSource)
    assert isinstance(t.run["ref"].source, XComRef)
    zipped = t.run["zipped"].source
    assert isinstance(zipped, ZipRef)
    assert zipped.has_default
    assert zipped.default is None
    assert isinstance(zipped.sources[1], ConcatRef)
    assert not t.run["shortest"].source.has_default
    assert t.get_dependency_ids() == {"a", "b"}


@pytest.mark.parametrize(
    ("args", "kwargs_type"),
    [
        pytest.param("{b: raw, $expand: {$x: up}}", XComRef, id="xcom"),
        pytest.param("{b: raw, $expand: [{p: 1}, {$x: up}]}", KwargsListSource, id="literal-list"),
    ],
)
def test_expand_key_moves_out_of_arguments(args, kwargs_type):
    t = _one(f"tasks:\n  - {{id: up, run: {{}}}}\n  - {{id: t, uses: X, with: {args}}}").tasks[1]
    assert isinstance(t.expand_kwargs, kwargs_type)
    assert "$expand" not in t.with_
    assert t.get_dependency_ids() == {"up"}


def test_expand_placeholder():
    t = _one(
        "tasks:\n  - {id: up, run: {}}\n"
        "  - {id: t, run: {p: {$: expand}, n: {$: expand, default: null}, s: {$: expand, default: 0}, "
        "$expand: {$x: up}}}"
    ).tasks[1]
    assert all(isinstance(t.run[k], ExpandPlaceholder) for k in ("p", "n", "s"))
    assert not t.run["p"].has_default
    assert t.run["n"].has_default
    assert t.run["n"].default is None
    assert t.run["s"].default == 0
    assert list(t.run) == ["p", "n", "s"]  # Order is the stub's parameter order.


@pytest.mark.parametrize(
    ("body", "message"),
    [
        pytest.param(
            "- {id: t, run: {p: {$: expand}}}",
            r"\['p'\] are \{\$: expand\}, but 'run:' has no \$expand key",
            id="placeholder-without-key",
        ),
        pytest.param(
            "- {id: t, run: {b: 1, $expand: [{}]}}",
            r"needs at least one \{\$: expand\} argument",
            id="key-without-placeholder",
        ),
        pytest.param(
            "- {id: t, uses: X, with: {p: {$: expand}, $expand: [{}]}}",
            r"\{\$: expand\} is only valid as an argument's whole value in a 'run:' task",
            id="placeholder-on-operator",
        ),
        pytest.param(
            "- {id: t, run: {p: {$: expand}, q: {$expand: [1]}, $expand: [{}]}}",
            r"both the \$expand key and \$expand on arguments \['q'\]",
            id="both-forms",
        ),
        pytest.param(
            "- {id: up, run: {}}\n- {id: t, uses: X, with: {q: {$expand: {$x: up, key: k}}}}",
            r"cannot expand over a non-return XCom \('up', key 'k'\)",
            id="keyed-xcom-argument",
        ),
        pytest.param(
            "- {id: up, run: {}}\n- {id: t, uses: X, with: {$expand: {$zip: [{$x: up, key: k}]}}}",
            r"cannot expand over a non-return XCom",
            id="keyed-xcom-kwargs",
        ),
        pytest.param(
            "- {id: up, run: {}}\n- {id: t, uses: X, with: {$expand: [{$x: up, key: k}]}}",
            r"cannot expand over a non-return XCom",
            id="keyed-xcom-kwargs-list",
        ),
        pytest.param(
            "- {id: up, run: {}}\n- {id: t, uses: X, with: {$expand: [{p: [{$x: up, key: k}]}]}}",
            r"cannot expand over a non-return XCom",
            id="keyed-xcom-in-row",
        ),
        pytest.param(
            "- {id: t, run: {p: {$expand: [{$x: up}]}}}",
            r"cannot contain a marker",
            id="marker-in-literal-list",
        ),
        pytest.param(
            "- {id: t, run: {p: {$: expand}, $expand: [1]}}",
            r"each item of a literal \$expand list must be a mapping or \$x",
            id="kwargs-scalar-item",
        ),
        pytest.param(
            "- {id: t, run: {p: {$: expand}, $expand: null}}",
            r"\$expand in 'run' needs a source",
            id="kwargs-null",
        ),
        pytest.param(
            "- {id: t, run: {$weird: 1}}", r"unexpected key '\$weird' in 'run'", id="other-dollar-key"
        ),
        pytest.param(
            "- {id: t, $expand: [{}]}", r"\$expand goes under 'with:' or 'run:'", id="task-level-key"
        ),
        pytest.param(
            "- {id: t, run: {p: {$: expand}}, with: {$expand: [{p: 1}]}}",
            r"a 'run:' task takes \$expand under 'run:', not 'with:'",
            id="kwargs-in-with-of-run-task",
        ),
        pytest.param(
            "- {id: t, run: {p: {$: expand}, $expand: [{p: 2}]}, with: {$expand: [{p: 3}]}}",
            r"a 'run:' task takes \$expand under 'run:', not 'with:'",
            id="kwargs-in-both-maps",
        ),
        pytest.param(
            "- {id: t, uses: X, map_index_template: x}", r"'map_index_template' is not supported", id="label"
        ),
        pytest.param(
            "- {id: t, run: {p: {$expand: {$map: {$x: up}, apply: f}}}}",
            r"\$map is not supported yet",
            id="map",
        ),
        pytest.param(
            "- {id: t, run: {p: {$zip: [{$x: up}]}}}", r"\$zip is only valid inside \$expand", id="zip"
        ),
        pytest.param(
            "- {id: t, run: {p: {cfg: {$expand: [1]}}}}",
            r"\$expand is only valid as an argument's whole value",
            id="nested-expand",
        ),
        pytest.param(
            "- {id: t, run: {p: [{$: expand}]}}",
            r"only valid as an argument's whole value in a 'run:' task",
            id="nested-placeholder",
        ),
        pytest.param("- {id: t, run: {p: {$: other}}}", r"unknown keyword 'other'", id="unknown-keyword"),
    ],
)
def test_mapping_rejected(body, message):
    with pytest.raises(YamlDagParseError, match=message):
        _one("tasks:\n" + textwrap.indent(textwrap.dedent(body), "  "))


@pytest.mark.parametrize(
    ("run", "message"),
    [
        pytest.param("{day: {$t: x}}", r"\$t is not supported in a 'run:' task", id="template"),
        pytest.param(
            "{day: {$template: x}}", r"\$template is not supported in a 'run:' task", id="template-long"
        ),
        pytest.param("{day: [{$t: x}]}", r"\$t is not supported in a 'run:' task", id="nested-template"),
        pytest.param(
            "{day: [{$template: x}]}",
            r"\$template is not supported in a 'run:' task",
            id="nested-template-long",
        ),
        pytest.param("{v: {$x: up, key: k}}", "non-return-value XCom", id="keyed-xcom"),
        pytest.param("{items: [{$x: up}]}", "nested inside a run argument", id="nested-xcom"),
        pytest.param(
            "{d: {$: expand}, $expand: [{d: {$t: x}}]}",
            r"\$t is not supported in a 'run:' task",
            id="row-template",
        ),
        pytest.param(
            "{d: {$: expand}, $expand: [{d: {$x: up, key: k}}]}",
            r"cannot expand over a non-return XCom",
            id="row-keyed-xcom",
        ),
        pytest.param(
            "{d: {$: expand}, $expand: [{d: [{$x: up}]}]}",
            "nested inside a run argument",
            id="row-nested-xcom",
        ),
    ],
)
def test_run_binding_rejected(run, message):
    with pytest.raises(YamlDagParseError, match=message):
        _one(f"tasks:\n  - {{id: up, run: {{}}}}\n  - {{id: t, run: {run}}}")


@pytest.mark.parametrize(
    "template",
    [
        pytest.param("{run: {p: {$expand: [1]}}}", id="value"),
        pytest.param("{with: {$expand: [{}]}}", id="key"),
    ],
)
def test_template_cannot_map(template):
    with pytest.raises(YamlDagParseError, match=r"only a task or group can use \$expand, not template 'tp'"):
        _one(f"templates: {{tp: {template}}}\ntasks:\n  - {{id: t, extends: tp}}")


def test_inherited_placeholder_without_expand_key_names_template():
    with pytest.raises(YamlDagParseError, match=r"inherits \{\$: expand\} from template\(s\) \['sig'\]"):
        _one("templates: {sig: {run: {p: {$: expand}}}}\ntasks:\n  - {id: t, extends: sig, run: {b: 1}}")


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(
            "templates: {sig: {run: {b: 1}}}\ntasks:\n  - {id: t, extends: sig, run: {p: {$: expand}}}",
            id="placeholder-in-task",
        ),
        pytest.param(
            "templates: {sig: {run: {p: {$: expand}}}}\n"
            "tasks:\n  - {id: t, extends: sig, run: {p: 1, q: {$: expand}}}",
            id="template-placeholder-overridden",
        ),
    ],
)
def test_own_placeholder_without_expand_key_names_no_template(body):
    with pytest.raises(
        YamlDagParseError, match=r"\['[pq]'\] are \{\$: expand\}, but 'run:' has no \$expand key"
    ):
        _one(body)


def test_placeholder_overridden_by_task_is_not_mapped():
    t = _one(
        "templates: {sig: {run: {p: {$: expand}, b: 1}}}\ntasks:\n  - {id: t, extends: sig, run: {p: x}}"
    ).tasks[0]
    assert not isinstance(t.run["p"], ExpandPlaceholder)
    assert list(t.run) == ["p", "b"]  # The template's order stays.


@pytest.mark.parametrize(
    ("value", "called"),
    [
        pytest.param("{$import: a.f}", False, id="value"),
        pytest.param("{$import: a.f, args: []}", True, id="empty-args"),
        pytest.param("{$import: a.f, args: }", True, id="null-args"),
        pytest.param("{$import: a.f, kwargs: {}}", True, id="empty-kwargs"),
        pytest.param("{$import: a.f, kwargs: }", True, id="null-kwargs"),
        pytest.param("{$import: a.f, args: [1], kwargs: {x: 2}}", True, id="both"),
    ],
)
def test_import_marker_called(value, called):
    ref = _task(f"- {{id: t, uses: X, with: {{a: {value}}}}}").with_["a"]
    assert isinstance(ref, ImportRef)
    assert ref.called is called


def test_import_marker_nested_operand():
    ref = _task("- {id: t, uses: X, with: {a: {$import: {$import: a.f, kwargs: {x: 1}}, args: []}}}").with_[
        "a"
    ]
    assert isinstance(ref.target, ImportRef)
    assert ref.target.called
    assert ref.import_path == "a.f"


def test_import_marker_nested_in_literal():
    value = _task("- {id: t, uses: X, with: {a: {k: [{$import: a.f}]}}}").with_["a"]
    assert isinstance(value, Literal)
    (ref,) = value.root["k"].root
    assert isinstance(ref, ImportRef)
    assert value.build_marker_flags() == (False, False)


def test_import_marker_does_not_take_flags_of_arguments():
    ref = _task("- {id: t, uses: X, with: {a: {$import: a.f, kwargs: {x: {$f: q.sql}}}}}").with_["a"]
    assert ref.build_marker_flags() == (False, False)


@pytest.mark.parametrize(
    "value",
    [
        pytest.param("{$import: a.f, args: [{$t: x}]}", id="args"),
        pytest.param("{$import: a.f, kwargs: {x: {$template: x}}}", id="kwargs"),
        pytest.param("{$import: a.f, kwargs: {x: [{a: {$t: {$f: x.txt}}}]}}", id="nested"),
    ],
)
def test_import_accepts_template_in_arguments(value):
    _task(f"- {{id: t, uses: X, on_retry_callback: {value}}}")


@pytest.mark.parametrize(
    ("value", "message"),
    [
        pytest.param(
            "{$import: a.f, x: 1}",
            r"'x' is not an option of \$import; put it under 'kwargs:' to pass it as an argument",
            id="unknown-option",
        ),
        pytest.param(
            "{$import: 1}", r"\$import takes an import path or a nested \$import, not 1", id="number"
        ),
        pytest.param(
            "{$import: {f: 1}}", r"\$import takes an import path or a nested \$import", id="mapping"
        ),
        pytest.param("{$import: ''}", r"\$import needs an import path", id="empty"),
        pytest.param("{$import: a.f, args: {x: 1}}", r"valid list", id="args-mapping"),
        pytest.param(
            "{$import: a.f, kwargs: {x: {$x: up}}}",
            r"\$x cannot be passed to \$import; the call runs when the Dag is parsed",
            id="xcom",
        ),
        pytest.param(
            "{$import: a.f, args: [{$expand: [1]}]}",
            r"\$expand cannot be passed to \$import; the call runs once",
            id="expand",
        ),
        pytest.param("{$import: a.f, args: [{$zip: []}]}", r"\$zip cannot be passed to \$import", id="zip"),
        pytest.param(
            "{$import: a.f, args: [{$nope: 1}]}", r"'\$'-prefixed keys are reserved", id="unknown-marker"
        ),
    ],
)
def test_import_marker_rejected(value, message):
    with pytest.raises(YamlDagParseError, match=message):
        _task(f"- {{id: up, run: {{}}}}\n- {{id: t, uses: X, with: {{a: {value}}}}}")


@pytest.mark.parametrize(
    ("task", "message"),
    [
        pytest.param(
            "{id: t, run: {a: {$import: a.f}}}",
            r"\$import cannot be expanded over or passed to a 'run:' task",
            id="run",
        ),
        pytest.param(
            "{id: t, run: {a: [{$import: a.f}]}}",
            r"\$import is not supported in a 'run:' task",
            id="nested-in-run",
        ),
        pytest.param(
            "{id: t, run: {a: {$: expand}, $expand: [{a: {$import: a.f}}]}}",
            r"\$import is not supported in a 'run:' task",
            id="run-expand-row",
        ),
        pytest.param(
            "{id: t, uses: X, with: {a: {$expand: {$import: a.f}}}}",
            r"\$import cannot be expanded over",
            id="expand-source",
        ),
        pytest.param(
            "{id: t, uses: X, with: {$expand: {$import: a.f}}}",
            r"\$import cannot be expanded over",
            id="expand-key-source",
        ),
        pytest.param(
            "{id: t, uses: X, with: {a: {$expand: [1, {k: {$import: a.f}}]}}}",
            r"a literal list to expand over cannot contain a marker",
            id="expand-literal-list",
        ),
    ],
)
def test_import_marker_misplaced(task, message):
    with pytest.raises(YamlDagParseError, match=message):
        _task(f"- {task}")


def test_import_marker_in_uses_expand_row():
    t = _task("- {id: t, uses: X, with: {$expand: [{a: {$import: a.f, args: []}}]}}")
    (row,) = t.expand_kwargs.root
    assert isinstance(row.root["a"], ImportRef)


def test_import_marker_key_is_literal_elsewhere():
    assert is_marker_key("$import")
    doc = _one("params: {p: {$import: a.f}}\nschedule: {uses: a.T, with: {x: {$import: a.f}}}\ntasks: []")
    assert doc.model_extra == {"params": {"p": {"$import": "a.f"}}}
    assert doc.schedule.with_ == {"x": {"$import": "a.f"}}


def _ids(doc) -> list[str]:
    return [str(node.dag_id) for node in doc.structure.root.iter_descendants()]


def test_group_items_are_nested_and_prefixed():
    doc = _one(
        """
        tasks:
          - id: start
          - group: transform
            tooltip: Transform it
            tasks:
              - id: join
              - group: checks
                prefix_group_id: false
                tasks:
                  - id: row_count
                  - group: deep
                    tasks: [{id: leaf}]
        """
    )
    group = doc.tasks[1]
    assert isinstance(group, Group)
    assert group.get_display_args() == {"tooltip": "Transform it"}
    assert isinstance(group.tasks[1], Group)
    assert _ids(doc) == [
        "start",
        "transform",
        "transform.join",
        "transform.checks",
        "row_count",
        "deep",
        "deep.leaf",
    ]
    assert group.tasks[0].task_id == "transform.join"


@pytest.mark.parametrize(
    ("ref", "target"),
    [
        pytest.param("transform.join", "transform.join", id="id-in-dag"),
        pytest.param(".row_count", "row_count", id="sibling"),
        pytest.param("..join", "transform.join", id="parent"),
        pytest.param("...start", "start", id="grandparent"),
        pytest.param("..checks.row_count", "row_count", id="path-through-unprefixed-group"),
        pytest.param(".dotted.id", "dotted.id", id="short-id-with-dots"),
    ],
)
def test_references_resolve_to_ids_in_the_dag(ref, target):
    doc = _one(
        f"""
        tasks:
          - id: start
          - group: transform
            tasks:
              - id: join
              - group: checks
                prefix_group_id: false
                tasks:
                  - id: row_count
                  - id: dotted.id
                  - {{id: t, run: {{v: {{$x: "{ref}"}}}}}}
        """
    )
    assert doc.tasks[1].tasks[1].tasks[2].run["v"].target == target


def test_needs_resolve_to_ids_in_the_dag():
    doc = _one(
        """
        tasks:
          - id: start
          - group: extract
            needs: [start]
            tasks:
              - id: orders
              - id: customers
                needs: [.orders]
          - id: join
            needs: [extract, extract.orders]
        """
    )
    assert doc.tasks[1].needs == ["start"]
    assert doc.tasks[1].tasks[1].needs == ["extract.orders"]
    assert doc.tasks[2].needs == ["extract", "extract.orders"]
    assert doc.structure.edges == [
        ("extract.orders", "extract.customers"),
        ("extract.orders", "join"),
        ("start", "extract"),
        ("extract", "join"),
    ]


def test_group_edges_apply_from_the_innermost_group_out():
    doc = _one(
        """
        tasks:
          - id: start
          - group: outer
            needs: [start]
            tasks:
              - id: a
              - group: inner
                needs: [.a]
                tasks: [{id: b}]
        """
    )
    # inner's edge goes first: outer's only root is then outer.a.
    assert doc.structure.edges == [("outer.a", "outer.inner"), ("start", "outer")]


def test_build_order_keeps_document_order_where_it_can():
    doc = _one(
        """
        tasks:
          - group: g
            tasks:
              - id: a
              - {id: b, run: {v: {$x: c}}}
          - {id: c, run: {v: {$x: g.a}}}
          - id: d
        """
    )
    assert [str(n.dag_id) for n in doc.structure.build_order] == ["g.a", "c", "g.b", "d"]


@pytest.mark.parametrize(
    ("body", "message"),
    [
        pytest.param("tasks: [{id: a, group: g, tasks: [{id: b}]}]", "exactly one of 'id'", id="both"),
        pytest.param("tasks: [{tasks: [{id: b}]}]", "exactly one of 'id'", id="neither"),
        pytest.param("tasks: [{group: g}]", "group 'g' has no tasks or groups", id="empty"),
        pytest.param("tasks: [{group: g, tasks: []}]", "group 'g' has no tasks or groups", id="empty-list"),
        pytest.param("tasks: [{group: g, run: {}, tasks: [{id: a}]}]", "Extra inputs", id="unknown-key"),
        pytest.param("tasks: [{group: g, retries: 1, tasks: [{id: a}]}]", "Extra inputs", id="task-arg"),
        pytest.param(
            "tasks: [{group: g, default_args: {}, tasks: [{id: a}]}]", "use a template", id="default-args"
        ),
        pytest.param(
            "tasks: [{group: g, add_suffix_on_collision: true, tasks: [{id: a}]}]",
            "cannot be referenced",
            id="suffix",
        ),
        pytest.param(
            "tasks: [{group: g, on_failure_callback: x, tasks: [{id: a}]}]",
            "put callbacks on its tasks",
            id="callback",
        ),
        pytest.param(
            "tasks: [{group: g, group_id: h, tasks: [{id: a}]}]", "comes from 'group'", id="group-id"
        ),
        pytest.param("tasks: [{group: g, parent_group: h, tasks: [{id: a}]}]", "parent group", id="parent"),
        pytest.param("tasks: [{group: g, dag: d, tasks: [{id: a}]}]", "'dag' is not supported", id="dag"),
        pytest.param("tasks: [{group: g, $x: a, tasks: [{id: a}]}]", "Extra inputs", id="dollar-key"),
        pytest.param(
            "tasks: [{group: g, with: {$x: 1}, tasks: [{id: a}]}]", "unexpected key '\\$x'", id="with-key"
        ),
        pytest.param(
            "tasks: [{group: g, tooltip: {$t: x}, tasks: [{id: a}]}]", "marker key '\\$t'", id="marker"
        ),
        pytest.param(
            "tasks: [{group: g, doc_md: {$t: x}, tooltip: 1, tasks: [{id: a}]}]",
            r"(?s)tasks\.0\.group\.tooltip\n.*tasks\.0\.group\.doc_md\n\s+Value error, doc_md takes a string, \$f, \$envsub or \$const, not \$t",
            id="doc-md-marker",
        ),
        pytest.param(
            "tasks: [{group: g, prefix_group_id: 'no', tasks: [{id: a}]}]", "valid boolean", id="bool"
        ),
        pytest.param("tasks: [{group: g.h, tasks: [{id: a}]}]", "should match pattern", id="dotted-group-id"),
        pytest.param("tasks: [{id: .a}]", "may not start with a dot", id="dotted-task-id"),
        pytest.param(
            "tasks: [{id: g}, {group: g, tasks: [{id: a}]}]", r"duplicate.*\['g'\]", id="task-and-group"
        ),
        pytest.param(
            "tasks: [{id: a}, {group: g, prefix_group_id: false, tasks: [{id: a}]}]",
            r"duplicate.*\['a'\]",
            id="unprefixed",
        ),
        pytest.param(
            "tasks: [{group: extract, tasks: [{id: orders}]}, {id: t, needs: [orders]}]",
            "unknown task or group 'orders'; did you mean 'extract.orders'",
            id="short-id-suggests-full-id",
        ),
        pytest.param("tasks: [{id: t, needs: [..t]}]", "goes above the Dag's top level", id="above-root"),
        pytest.param(
            "tasks: [{group: g, tasks: [{id: a, needs: [.ghost]}]}]",
            "unknown task or group '.ghost', relative to group 'g'",
            id="unknown-relative",
        ),
        pytest.param(
            "tasks: [{group: g, tasks: [{id: a}]}, {id: t, run: {v: {$x: g}}}]",
            "\\$x names a task, but 'g' is a group",
            id="xcom-group",
        ),
        pytest.param(
            "templates: {tpl: {retries: 1}}\ntasks: [{id: t, needs: [tpl]}]",
            "it is a template, not a task or group",
            id="needs-template",
        ),
        pytest.param(
            "tasks: [{id: a}, {id: t, extends: [a]}]",
            "'a' in 'extends' is a task or group id, not a template",
            id="extends-id",
        ),
        pytest.param(
            "tasks: [{group: g, needs: [g], tasks: [{id: a}]}]", "depends on itself", id="group-self"
        ),
        pytest.param(
            "tasks: [{group: g, needs: [g.a], tasks: [{id: a}]}]", "which it contains", id="group-member"
        ),
        pytest.param(
            "tasks: [{group: g, tasks: [{group: h, needs: [g], tasks: [{id: a}]}]}]",
            "which encloses it",
            id="group-enclosing",
        ),
        pytest.param(
            "tasks: [{group: g, tasks: [{id: a, needs: [..g]}]}]", "which encloses it", id="task-enclosing"
        ),
        pytest.param(
            "tasks: [{group: g, needs: [t], tasks: [{id: a}]}, {id: t, needs: [g]}]",
            r"dependency cycle among tasks: .*through the needs: of group\(s\) \['g'\]",
            id="cycle-through-group",
        ),
    ],
)
def test_group_errors(body, message):
    with pytest.raises(YamlDagParseError, match=message):
        _one(body)


@pytest.mark.parametrize(
    ("body", "message"),
    [
        pytest.param(
            "templates: {tpl: {run: {}}}\ntasks: [{group: g, extends: tpl, tasks: [{id: a}]}]",
            "group 'g': template 'tpl' gives it 'run', which a group does not take",
            id="run-into-group",
        ),
        pytest.param(
            "templates: {tpl: {tasks: [{id: a}]}}\ntasks: [{id: t, extends: tpl}]",
            "task 't': template 'tpl' gives it 'tasks:', which only a group takes",
            id="tasks-into-task",
        ),
        pytest.param(
            "templates: {tpl: {tasks: [{id: a}]}}\ntasks: [{group: g, extends: tpl, tasks: [{id: b}]}]",
            "cannot write 'tasks:', since template 'tpl' gives it tasks",
            id="tasks-on-both",
        ),
        pytest.param(
            "templates: {tpl: {tooltip: t}}\ntasks: [{group: g, extends: tpl}]",
            "group 'g' has no tasks or groups",
            id="empty-after-merge",
        ),
        pytest.param(
            "templates: {tpl: {tasks: [{id: a, needs: [start]}]}}\n"
            "tasks: [{id: start}, {group: g, extends: tpl}]",
            "template 'tpl' refers to 'start' by its id in the Dag",
            id="absolute-ref",
        ),
        pytest.param(
            "templates: {tpl: {tasks: [{id: a, run: {v: {$x: ..start}}}]}}\n"
            "tasks: [{id: start}, {group: g, extends: tpl}]",
            "reference '..start' leaves group template 'tpl'",
            id="relative-ref-leaves",
        ),
        pytest.param(
            "templates:\n  step: {needs: [start]}\n  tpl: {tasks: [{id: a, extends: step}]}\n"
            "tasks: [{id: start}, {group: g, extends: tpl}]",
            "template 'tpl' refers to 'start'",
            id="ref-from-task-template",
        ),
        pytest.param(
            "templates: {tpl: {needs: [.start], tasks: [{id: a}]}}\ntasks: [{id: start}, {group: g, extends: tpl}]",
            "template 'tpl' refers to '.start' from the group itself",
            id="group-level-needs",
        ),
        pytest.param(
            "templates: {tpl: {tasks: [{group: inner, extends: tpl}]}}\ntasks: [{group: g, extends: tpl}]",
            "template cycle via 'tpl'",
            id="nested-cycle",
        ),
        pytest.param(
            "templates: {tpl: {with: {$expand: [{n: 1}]}, tasks: [{id: a}]}}\n"
            "tasks: [{group: g, extends: tpl}]",
            "only a task or group can use \\$expand",
            id="expand-in-template",
        ),
    ],
)
def test_group_template_errors(body, message):
    with pytest.raises(YamlDagParseError, match=message):
        _one(body)


def test_group_template_is_merged_into_the_group():
    doc = _one(
        """
        templates:
          regional_load:
            tooltip: Load one region
            with: {region: eu, size: 1}
            tasks:
              - id: extract
                run: {region: {$arg: region}, size: {$arg: size}}
              - id: load
                needs: [.extract]
                run: {rows: {$x: .extract}}
        tasks:
          - group: us
            extends: [regional_load]
            with: {region: us}
          - id: publish
            needs: [us]
            run: {rows: {$x: us.load}}
        """
    )
    us = doc.tasks[0]
    assert us.tooltip == "Load one region"
    extract, load = us.tasks
    assert extract.run["region"].root == "us"  # The group's own with: wins, key by key.
    assert extract.run["size"].root == 1
    assert load.needs == ["us.extract"]
    assert load.run["rows"].target == "us.extract"


def test_arg_reads_the_innermost_binding():
    doc = _one(
        """
        tasks:
          - id: up
          - group: outer
            with: {n: 1, m: {$x: up}}
            tasks:
              - group: inner
                with: {n: 2, k: {$arg: n}}
                tasks:
                  - {id: a, run: {n: {$arg: n}, k: {$arg: k}, m: {$arg: m}}}
        """
    )
    task = doc.tasks[1].tasks[0].tasks[0]
    assert task.run["n"].root == 2
    assert task.run["k"].root == 1
    assert isinstance(m := task.run["m"], XComRef)
    assert m.target == "up"
    assert task.get_dependency_ids() == {"up"}


def test_arg_bound_to_relative_xcom_resolves_where_the_group_is_written():
    doc = _one(
        """
        tasks:
          - group: outer
            tasks:
              - id: up
              - group: inner
                with: {rows: {$x: .up}}
                tasks:
                  - {id: a, run: {rows: {$arg: rows}}}
        """
    )
    assert doc.tasks[0].tasks[1].tasks[0].run["rows"].target == "outer.up"


def test_arg_at_reads_part_of_the_bound_value():
    doc = _one(
        """
        tasks:
          - id: up
          - group: g
            with:
              sources: [a, {$x: up}]
              config: {region: eu, buckets: [raw, clean]}
            tasks:
              - id: first
                run:
                  name: {$arg: sources, at: 0}
                  bucket: {$arg: config, at: [buckets, -1]}
              - id: second
                run: {tables: {$arg: sources, at: [1]}}
        """
    )
    first, second = doc.tasks[1].tasks
    assert first.run["name"].root == "a"
    assert first.run["bucket"].root == "clean"
    assert first.get_dependency_ids() == set()
    assert isinstance(tables := second.run["tables"], XComRef)
    assert second.get_dependency_ids() == {"up"} == {tables.target}


def test_arg_at_in_a_group_argument_reads_the_outer_binding():
    doc = _one(
        """
        tasks:
          - group: outer
            with: {pairs: [[a, b], [c, d]]}
            tasks:
              - group: inner
                with: {pair: {$arg: pairs, at: 1}}
                tasks:
                  - {id: t, run: {v: {$arg: pair, at: 0}}}
        """
    )
    assert doc.tasks[0].tasks[0].tasks[0].run["v"].root == "c"


@pytest.mark.parametrize(
    ("bound", "at", "message"),
    [
        pytest.param("{a: 1}", "b", r"\$arg 'n' has no key 'b'", id="missing-key"),
        pytest.param("[1, 2]", "2", r"\$arg 'n' has no index 2; it has 2 items", id="out-of-range"),
        pytest.param("[1, 2]", "-3", r"\$arg 'n' has no index -3", id="out-of-range-negative"),
        pytest.param("{a: 1}", "0", r"\$arg 'n' is a mapping, read with a key, not 0", id="index-on-mapping"),
        pytest.param("[1]", "a", r"\$arg 'n' is a list, read with an index, not 'a'", id="key-on-list"),
        pytest.param(
            "{a: [1]}",
            "[a, 0, 0]",
            r"cannot read 0 of \$arg 'n' at \['a', 0\], which is not a list",
            id="scalar",
        ),
        pytest.param(
            "{$x: up}", "0", r"which is \$x 'up'; its value is known only at run time", id="into-xcom"
        ),
        pytest.param("{$const: [1]}", "0", r"which is \$const, not a list or mapping", id="into-marker"),
        pytest.param("[1]", "[]", "'at' needs at least one key or index", id="empty"),
        pytest.param("[1]", "true", "valid", id="bool"),
        pytest.param("[1]", "1.5", "valid", id="float"),
    ],
)
def test_arg_at_errors(bound, at, message):
    body = f"tasks: [{{id: up}}, {{group: g, with: {{n: {bound}}}, tasks: [{{id: a, run: {{v: {{$arg: n, at: {at}}}}}}}]}}]"
    with pytest.raises(YamlDagParseError, match=message):
        _one(body)


@pytest.mark.parametrize(
    ("body", "message"),
    [
        pytest.param(
            "tasks: [{group: g, with: {n: {$import: os.getcwd}}, tasks: [{id: a, run: {v: {$arg: n}}}]}]",
            r"task 'g.a': \$import is not supported in a 'run:' task",
            id="import-into-run",
        ),
        pytest.param(
            "tasks: [{id: a, run: {n: {$arg: n}}}]", "task 'a': no enclosing group binds 'n'", id="unbound"
        ),
        pytest.param(
            "tasks: [{group: g, tasks: [{id: a, with: {n: 1}, run: {m: {$arg: n}}}]}]",
            "no enclosing group binds 'n'",
            id="task-with-binds-nothing",
        ),
        pytest.param(
            "tasks: [{group: g, with: {n: 1}, tasks: [{id: a, run: {v: [{$arg: n}]}}]}]",
            "\\$arg is only valid as an argument's whole value",
            id="nested-in-list",
        ),
        pytest.param(
            "tasks: [{group: g, with: {n: 1}, tasks: [{id: a, uses: X, with: {v: {$expand: {$arg: n}}}}]}]",
            "\\$arg is only valid as an argument's whole value",
            id="expand-source",
        ),
        pytest.param(
            "tasks: [{group: g, with: {n: 1}, tasks: [{id: a, run: {v: {$arg: {$x: b}}}}]}]",
            "valid string",
            id="marker-inside",
        ),
        pytest.param(
            "tasks: [{group: g, with: {n: {$t: x}}, tasks: [{id: a, run: {v: {$arg: n}}}]}]",
            "task 'g.a': \\$t is not supported in a 'run:' task",
            id="bound-value-checked-for-run",
        ),
    ],
)
def test_arg_errors(body, message):
    with pytest.raises(YamlDagParseError, match=message):
        _one(body)


def test_published_schema_accepts_groups():
    schema = json.loads(SCHEMA_PATH.read_text())
    doc = {
        "$schema": HEAD_SCHEMA,
        "dag_id": "d",
        "tasks": [
            {
                "group": "g",
                "tooltip": "t",
                "with": {"n": 1, "f": {"$import": "os.getcwd"}},
                "tasks": [
                    {"id": "a", "run": {"n": {"$arg": "n"}, "m": {"$arg": "n", "at": 0}}},
                    {"id": "d", "uses": "x.Y", "with": {"f": {"$arg": "f"}}},
                    {"id": "c", "run": {"n": {"$arg": "n", "at": ["k", 0]}}},
                    {"group": "h", "tasks": [{"id": "b"}]},
                ],
            }
        ],
    }
    jsonschema.validate(doc, schema)


@pytest.mark.parametrize(
    "item",
    [
        pytest.param({"id": "a", "group": "g", "tasks": [{"id": "b"}]}, id="both"),
        pytest.param({"group": "g.h", "tasks": [{"id": "b"}]}, id="dotted-group"),
        pytest.param({"id": ".a"}, id="dotted-task"),
        pytest.param({"group": "g", "retries": 1, "tasks": [{"id": "b"}]}, id="unknown-group-key"),
        pytest.param({"group": "g", "with": {"$x": 1}, "tasks": [{"id": "b"}]}, id="dollar-group-argument"),
        pytest.param({"id": "a", "run": {"n": {"$arg": "n", "at": []}}}, id="empty-at"),
        pytest.param({"id": "a", "run": {"n": {"$arg": "n", "at": [1.5]}}}, id="float-at"),
    ],
)
def test_published_schema_rejects_invalid_groups(item):
    schema = json.loads(SCHEMA_PATH.read_text())
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({"$schema": HEAD_SCHEMA, "dag_id": "d", "tasks": [item]}, schema)


def test_envsub_value(monkeypatch):
    monkeypatch.setenv("BUCKET", "data")
    t = _task("- {id: t, uses: X, with: {a: {$envsub: 's3://${BUCKET}'}, c: {$const: {$envsub: '${NO}'}}}}")
    assert isinstance(t.with_["a"], EnvsubRef)
    assert t.with_["a"].value == "s3://data"
    assert t.with_["c"].value == {"$envsub": "${NO}"}


def test_envsub_in_document_strings_and_references(monkeypatch):
    monkeypatch.setenv("ENV", "dev")
    text = f"""
        $schema: {HEAD_SCHEMA}
        dag_id: {{$envsub: "etl_${{ENV}}"}}
        schedule: {{$envsub: "${{CRON:-@daily}}"}}
        templates:
          base_dev: {{uses: my.Op}}
          mid: {{extends: {{$envsub: "base_${{ENV}}"}}, retries: 1}}
        tasks:
          - {{id: {{$envsub: "a_${{ENV}}"}}, extends: [{{$envsub: "${{TP:-mid}}"}}]}}
          - id: {{$const: b}}
            uses: {{$envsub: "my.${{OP:-Other}}"}}
            needs: [{{$envsub: "a_${{ENV}}"}}]
          - id: c
            uses: X
            with:
              x: {{$x: {{$envsub: "a_${{ENV}}"}}, key: {{$envsub: "k_${{ENV}}"}}}}
              t: {{$t: {{$envsub: "${{ENV}} {{{{ ds }}}}"}}}}
              f: {{$f: {{$envsub: "${{ENV}}.sql"}}}}
              i: {{$import: {{$envsub: "my.${{ENV}}"}}}}
    """
    (doc,) = parse_documents(textwrap.dedent(text))
    assert doc.dag_id == "etl_dev"
    assert doc.schedule == "@daily"
    a, b, c = doc.tasks
    assert (a.id_, a.uses, a.model_extra) == ("a_dev", "my.Op", {"retries": 1})
    assert (b.id_, b.uses, b.needs) == ("b", "my.Other", ["a_dev"])
    assert (c.with_["x"].target, c.with_["x"].key) == ("a_dev", "k_dev")
    assert c.with_["t"].source == "dev {{ ds }}"
    assert c.with_["f"].path == "dev.sql"
    assert c.with_["i"].import_path == "my.dev"
    assert c.get_dependency_ids() == {"a_dev"}


@pytest.mark.parametrize(
    ("body", "message"),
    [
        pytest.param(
            "tasks: [{id: t, uses: X, with: {a: {$envsub: '${NO}'}}}]", "'NO' .* is not set", id="with"
        ),
        pytest.param("tasks: [{id: {$envsub: '${NO}'}}]", "'NO' .* is not set", id="task-id"),
        pytest.param("tasks: [{id: {$envsub: '${NO:-}'}}]", "at least 1 character", id="empty-task-id"),
        pytest.param("tasks: [{id: t, extends: {$envsub: '${NO}'}}]", "'NO' .* is not set", id="extends"),
        pytest.param("tasks: [{id: {$envsub: '${NO:-x}', y: 1}}]", "it takes no options", id="option"),
        pytest.param("tasks: [{id: {$const: 5}}]", r"\$const here takes a string, not 5", id="const-type"),
        pytest.param("tasks: [{id: t, with: {a: {$x: {$const: t}}}}]", "valid string", id="const-operand"),
        pytest.param("schedule: {$const: {uses: T}}", r"\$const here takes a string", id="const-schedule"),
        pytest.param("on_failure_callback: {$envsub: '${NO:-x}'}", r"takes an \$import", id="callback"),
        pytest.param(
            "tasks: [{id: t, uses: X, with: {a: {$import: {$envsub: '${NO:-}'}}}}]",
            r"\$import needs an import path",
            id="empty-import-path",
        ),
        pytest.param(
            "tasks: [{group: {$envsub: '${NO:-a.b}'}, tasks: [{id: a}]}]",
            "should match pattern",
            id="group-id",
        ),
        pytest.param(
            "tasks: [{group: g, ui_color: {$envsub: '${NO}'}, tasks: [{id: a}]}]",
            "'NO' .* is not set",
            id="group-display-argument",
        ),
        pytest.param(
            "tasks: [{group: g, prefix_group_id: {$envsub: '${NO:-x}'}, tasks: [{id: a}]}]",
            "argument 'prefix_group_id' takes",
            id="group-display-argument-type",
        ),
        pytest.param(
            "tasks: [{group: g, tooltip: {$const: 1}, tasks: [{id: a}]}]",
            "valid string",
            id="group-display-argument-const-type",
        ),
        pytest.param(
            "tasks: [{group: g, with: {n: 1}, tasks: [{id: a, run: {v: {$arg: {$envsub: '${NO:-n}'}}}}]}]",
            "valid string",
            id="arg-name",
        ),
        pytest.param(
            "tasks: [{group: g, with: {n: [1]}, tasks: [{id: a, run: {v: {$arg: n, at: {$envsub: '${NO:-0}'}}}}]}]",
            "valid list",
            id="arg-at",
        ),
    ],
)
def test_envsub_rejected(monkeypatch, body, message):
    monkeypatch.delenv("NO", raising=False)
    with pytest.raises(YamlDagParseError, match=message):
        _one(body)


def test_envsub_in_group(monkeypatch):
    monkeypatch.setenv("ENV", "dev")
    monkeypatch.setenv("PREFIX", "False")
    doc = _one(
        """
        templates:
          load_dev:
            tooltip: {$envsub: "Load ${ENV}"}
            tasks:
              - {id: {$envsub: "a_${ENV}"}}
              - {id: b, needs: [{$envsub: ".a_${ENV}"}]}
        tasks:
          - id: start
          - group: {$envsub: "g_${ENV}"}
            extends: {$envsub: "load_${ENV}"}
            needs: [{$envsub: "${UPSTREAM:-start}"}]
            group_display_name: {$const: G}
          - group: h
            prefix_group_id: {$envsub: "${PREFIX}"}
            tasks: [{id: c, needs: [{$envsub: "g_${ENV}.b"}]}]
        """
    )
    assert _ids(doc) == ["start", "g_dev", "g_dev.a_dev", "g_dev.b", "h", "c"]
    assert doc.tasks[1].get_display_args() == {"tooltip": "Load dev", "group_display_name": "G"}
    assert doc.structure.edges == [("g_dev.a_dev", "g_dev.b"), ("g_dev.b", "c"), ("start", "g_dev")]


@pytest.mark.parametrize(
    "item",
    [
        pytest.param("{id: a, needs: [{$envsub: '${REF}'}]}", id="needs"),
        pytest.param("{id: a, run: {v: {$x: {$envsub: '${REF}'}}}}", id="xcom"),
    ],
)
def test_envsub_reference_may_not_leave_group_template(monkeypatch, item):
    monkeypatch.setenv("REF", "outside")
    with pytest.raises(YamlDagParseError, match="template 'tp' refers to 'outside' by its id in the Dag"):
        _one(f"templates: {{tp: {{tasks: [{item}]}}}}\ntasks: [{{id: outside}}, {{group: g, extends: tp}}]")


def test_envsub_id_in_extends_is_not_a_template(monkeypatch):
    monkeypatch.setenv("ENV", "dev")
    with pytest.raises(YamlDagParseError, match="'a_dev' in 'extends' is a task or group id"):
        _one("tasks: [{id: {$envsub: 'a_${ENV}'}}, {id: b, extends: a_dev}]")


def test_envsub_in_unused_template_is_not_evaluated(monkeypatch):
    monkeypatch.delenv("NO", raising=False)
    _one("templates: {tp: {extends: {$envsub: '${NO}'}, with: {a: {$envsub: '${NO}'}}}}\ntasks: [{id: t}]")


def test_published_schema_rejects_envsub_uses_with_run():
    validator = jsonschema.Draft202012Validator(json.loads(SCHEMA_PATH.read_text()))
    task = {"id": "t", "uses": {"$envsub": "${NO:-X}"}, "run": {}}
    assert list(validator.iter_errors({"$schema": HEAD_SCHEMA, "dag_id": "d", "tasks": [task]}))


def test_mapped_group_binds_mapped_arguments_and_substitutes_partial_ones():
    doc = _one(
        """
        tasks:
          - id: regions
          - group: g
            with:
              bucket: raw
              region: {$expand: {$x: regions}}
              size: {$expand: [1, 2]}
            tasks:
              - id: a
                run: {bucket: {$arg: bucket}, region: {$arg: region}}
              - group: inner
                with: {r: {$arg: region}}
                tasks:
                  - {id: b, run: {r: {$arg: r}}}
        """
    )
    group = doc.tasks[1]
    a, inner = group.tasks
    assert a.run["bucket"].root == "raw"
    assert a.run["region"] == inner.tasks[0].run["r"]
    assert isinstance(region := a.run["region"], MappedArgRef)
    assert (region.group_id, region.name) == ("g", "region")
    assert a.get_dependency_ids() == {"regions"}
    assert ("regions", "g") in doc.structure.edges


def test_mapped_group_by_expand_key_binds_its_placeholders():
    doc = _one(
        """
        tasks:
          - group: g
            with:
              source: {$: expand}
              mode: append
              $expand: [{source: a}, {source: b, extra: 1}]
            tasks:
              - {id: copy, run: {src: {$arg: source}, mode: {$arg: mode}}}
        """
    )
    group = doc.tasks[0]
    assert isinstance(group.expand_kwargs, KwargsListSource)
    copy = group.tasks[0]
    assert copy.run["src"] == MappedArgRef(group_id="g", name="source", source_refs=[])
    assert copy.run["mode"].root == "append"


@pytest.mark.parametrize(
    ("rows", "reader"),
    [
        pytest.param(
            "[{c: 2}]",
            "{id: t, uses: airflow.providers.standard.operators.bash.BashOperator, "
            "with: {bash_command: {$arg: b}}}",
            id="uses-task",
        ),
        pytest.param("[{b: 1}, {$x: rows}]", "{id: t, run: {v: {$arg: b}}}", id="run-task-xcom-row"),
    ],
)
def test_mapped_group_key_missing_from_literal_element_loads(rows, reader):
    doc = _one(
        f"""
        tasks:
          - id: rows
          - group: g
            with: {{b: {{$: expand}}, $expand: {rows}}}
            tasks: [{reader}]
        """
    )
    assert doc.tasks[1].tasks[0].id_ == "t"


def test_mapped_group_template_declares_signature():
    doc = _one(
        """
        templates:
          copy_table:
            with: {source: {$: expand}, mode: append}
            tasks:
              - {id: copy, run: {source: {$arg: source}, mode: {$arg: mode}}}
        tasks:
          - id: pairs
          - group: daily
            extends: [copy_table]
            with: {mode: overwrite, $expand: {$x: pairs}}
        """
    )
    group = doc.tasks[1]
    assert isinstance(group.expand_kwargs, XComRef)
    assert group.tasks[0].run["mode"].root == "overwrite"
    assert group.tasks[0].get_dependency_ids() == {"pairs"}


@pytest.mark.parametrize(
    ("body", "message"),
    [
        pytest.param(
            "tasks: [{group: g, with: {a: {$expand: [1]}, b: {$: expand}, $expand: [{b: 1}]}, tasks: [{id: t}]}]",
            r"group 'g' may not use both the \$expand key and \$expand on arguments \['a'\]",
            id="both-forms",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$: expand, default: 1}, $expand: [{b: 1}]}, tasks: [{id: t}]}]",
            r"group 'g': \['b'\] cannot have a default",
            id="placeholder-default",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$: expand}}, tasks: [{id: t}]}]",
            r"\['b'\] are \{\$: expand\}, but 'with:' has no \$expand key",
            id="placeholder-without-key",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: 1, $expand: [{b: 1}]}, tasks: [{id: t}]}]",
            r"an \$expand key needs at least one \{\$: expand\} argument",
            id="key-without-placeholder",
        ),
        pytest.param(
            "tasks: [{group: g, $expand: [{b: 1}], tasks: [{id: t}]}]",
            r"\$expand goes under 'with:', not at group level",
            id="key-at-group-level",
        ),
        pytest.param(
            "tasks: [{group: g, with: {$expand: null, b: {$: expand}}, tasks: [{id: t}]}]",
            "needs a source to expand over",
            id="key-without-source",
        ),
        pytest.param(
            "tasks: [{id: u}, {group: g, with: {b: {$expand: {$x: u, key: k}}}, tasks: [{id: t}]}]",
            "cannot expand over a non-return XCom",
            id="non-return-xcom",
        ),
        pytest.param(
            "tasks: [{id: u}, {group: g, with: {b: {$: expand}, $expand: [{b: {$x: u}}]}, tasks: [{id: t}]}]",
            r"a literal \$expand row of a group cannot hold \$t or \$x",
            id="xcom-in-row",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$expand: {$x: g.t}}}, tasks: [{id: t}]}]",
            "group 'g' cannot expand over task 'g.t', which it contains",
            id="expand-over-own-task",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$expand: [1]}}, tasks: [{id: t, uses: X, with: {v: {$expand: [1]}}}]}]",
            r"task 'g.t' is mapped inside mapped group 'g'; \$expand inside a mapped group is not supported",
            id="mapped-task-inside",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$expand: [1]}}, tasks: [{group: h, tasks: [{id: t, run: "
            "{v: {$: expand}, $expand: [{v: 1}]}}]}]}]",
            r"task 'g.h.t' is mapped inside mapped group 'g'",
            id="mapped-task-nested",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$expand: [1]}}, tasks: [{group: h, with: {c: {$expand: [1]}}, "
            "tasks: [{id: t}]}]}]",
            r"group 'g.h' is mapped inside mapped group 'g'",
            id="mapped-group-inside",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$expand: [[1]]}}, tasks: [{id: t, run: {v: {$arg: b, at: 0}}}]}]",
            r"cannot read 0 of \$arg 'b', which is mapped in group 'g'; its value is known only at run time",
            id="at-on-mapped-argument",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$expand: [[1]]}}, tasks: [{group: h, with: {c: {$arg: b}}, "
            "tasks: [{id: t, run: {v: {$arg: c, at: 0}}}]}]}]",
            r"cannot read 0 of \$arg 'c', which is mapped in group 'g'",
            id="at-on-mapped-argument-passed-on",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$expand: [1]}}, tasks: [{id: t, run: {v: {$: expand}}}]}]",
            r"but 'run:' has no \$expand key; to read an argument of an enclosing group, use \{\$arg: name\}",
            id="task-placeholder-suggests-arg",
        ),
        pytest.param(
            "templates: {tpl: {with: {b: {$expand: [1]}}}}\ntasks: [{group: g, extends: tpl, tasks: [{id: t}]}]",
            r"only a task or group can use \$expand, not template 'tpl'",
            id="expand-value-in-template",
        ),
        pytest.param(
            "templates: {tpl: {with: {b: {$: expand}, $expand: [{b: 1}]}}}\n"
            "tasks: [{group: g, extends: tpl, tasks: [{id: t}]}]",
            r"only a task or group can use \$expand, not template 'tpl'",
            id="expand-key-in-template",
        ),
        pytest.param(
            "templates: {tpl: {with: {b: {$: expand}}}}\ntasks: [{group: g, extends: tpl, tasks: [{id: t}]}]",
            r"group 'g' inherits \{\$: expand\} from template\(s\) \['tpl'\], but its 'with:' has no",
            id="inherited-placeholder-without-key",
        ),
        pytest.param(
            "tasks: [{group: g, with: {b: {$: expand}, $expand: [{b: 1}, {c: 2}, {c: 3}]}, "
            "tasks: [{id: t, run: {v: {$arg: b}}}]}]",
            r"task 'g\.t': \$arg 'b' of mapped group 'g' is missing from literal \$expand element\(s\) \[1, 2\]",
            id="run-task-reads-key-missing-from-literal-element",
        ),
    ],
)
def test_mapped_group_errors(body, message):
    with pytest.raises(YamlDagParseError, match=message):
        _one(body)


def test_published_schema_accepts_mapped_groups():
    schema = json.loads(SCHEMA_PATH.read_text())
    doc = {
        "$schema": HEAD_SCHEMA,
        "dag_id": "d",
        "tasks": [
            {"group": "g", "with": {"n": {"$expand": [1, 2]}, "m": 0}, "tasks": [{"id": "a"}]},
            {
                "group": "h",
                "with": {"n": {"$": "expand"}, "$expand": [{"n": 1}]},
                "tasks": [{"id": "b", "run": {"n": {"$arg": "n"}}}],
            },
        ],
    }
    jsonschema.validate(doc, schema)

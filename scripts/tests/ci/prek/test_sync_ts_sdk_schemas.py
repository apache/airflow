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
import sync_ts_sdk_schemas as syncer

DAG_SCHEMA, SUPERVISOR_SCHEMA, TIMETABLE_PARAMS = syncer.VENDORED_SCHEMAS


@pytest.fixture
def repo(tmp_path):
    """A checkout holding every source and every vendored copy, all in step."""
    for schema in syncer.VENDORED_SCHEMAS:
        for relative_path in (schema.source, schema.vendored):
            path = tmp_path / relative_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f'{{"title": "{schema.source.name}"}}')
    return tmp_path


def test_every_schema_is_vendored_inside_the_ts_module():
    # A copy outside ts-sdk/ would leave `pnpm run generate:*` reaching across the monorepo,
    # which is the coupling vendoring removes.
    for schema in syncer.VENDORED_SCHEMAS:
        assert str(schema.vendored).startswith("ts-sdk/schema/"), schema.vendored
        assert not str(schema.source).startswith("ts-sdk/"), schema.source


def test_a_copy_in_step_is_left_alone(repo):
    assert syncer.refresh(DAG_SCHEMA, repo) is False


def test_a_stale_copy_is_overwritten_from_its_source(repo):
    vendored_path = repo / SUPERVISOR_SCHEMA.vendored
    vendored_path.write_text('{"title": "stale"}')

    assert syncer.refresh(SUPERVISOR_SCHEMA, repo) is True
    assert vendored_path.read_bytes() == (repo / SUPERVISOR_SCHEMA.source).read_bytes()


def test_a_missing_copy_is_created(repo):
    vendored_path = repo / DAG_SCHEMA.vendored
    vendored_path.unlink()

    assert syncer.refresh(DAG_SCHEMA, repo) is True
    assert vendored_path.read_bytes() == (repo / DAG_SCHEMA.source).read_bytes()


def test_a_missing_source_is_an_error_not_a_silent_pass(repo):
    # Overwriting the copy with nothing, or reporting success, would both hide that the
    # schema moved on the Python side.
    (repo / DAG_SCHEMA.source).unlink()

    with pytest.raises(SystemExit, match=str(DAG_SCHEMA.source)):
        syncer.refresh(DAG_SCHEMA, repo)


# The reports are asserted whole rather than by fragment: this is the hook's entire output
# to whoever tripped it, so a recipe going missing or two refreshes running together should
# fail the test, not pass it quietly.
DAG_SCHEMA_REPORT = """\
Refreshed ts-sdk/schema/dag-schema.json from airflow-core/src/airflow/serialization/schema.json.

Review the diff, regenerate what it feeds, and commit both it and \
ts-sdk/src/generated/dag-schema-fields.ts:

    (cd ts-sdk && pnpm run generate:dag-schema)"""

SUPERVISOR_SCHEMA_REPORT = """\
Refreshed ts-sdk/schema/supervisor-schema.json from \
task-sdk/src/airflow/sdk/execution_time/schema/schema.json.

Review the diff, regenerate what it feeds, and commit both it and \
ts-sdk/src/generated/supervisor.ts:

    (cd ts-sdk && pnpm run generate:supervisor)"""


TIMETABLE_PARAMS_REPORT = """\
Refreshed ts-sdk/schema/timetable-params.json from \
airflow-core/src/airflow/serialization/lang_sdk/timetable_params.json.

Review the diff and commit it."""


def test_copies_in_step_pass_and_name_what_was_compared():
    exit_code, report = syncer.format_report(())

    assert exit_code == 0
    assert report == (
        "ts-sdk/schema/dag-schema.json, ts-sdk/schema/supervisor-schema.json, "
        "ts-sdk/schema/timetable-params.json match the schemas they are vendored from."
    )


def test_a_refreshed_dag_schema_fails_and_says_what_to_regenerate():
    exit_code, report = syncer.format_report((DAG_SCHEMA,))

    assert exit_code == 1
    assert report == DAG_SCHEMA_REPORT


def test_a_refreshed_supervisor_schema_fails_and_says_what_to_regenerate():
    exit_code, report = syncer.format_report((SUPERVISOR_SCHEMA,))

    assert exit_code == 1
    assert report == SUPERVISOR_SCHEMA_REPORT


def test_a_refreshed_timetable_snapshot_fails_without_a_recipe():
    # Nothing is generated from the snapshot, so there is no command to run.
    exit_code, report = syncer.format_report((TIMETABLE_PARAMS,))

    assert exit_code == 1
    assert report == TIMETABLE_PARAMS_REPORT


def test_every_refreshed_report_is_listed_separately():
    exit_code, report = syncer.format_report(syncer.VENDORED_SCHEMAS)

    assert exit_code == 1
    assert report == f"{DAG_SCHEMA_REPORT}\n\n{SUPERVISOR_SCHEMA_REPORT}\n\n{TIMETABLE_PARAMS_REPORT}"

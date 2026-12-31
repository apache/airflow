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
"""The snapshot of the arguments a language SDK can send for a built-in timetable."""

from __future__ import annotations

import importlib.util
import json
import re
from types import ModuleType
from typing import Any

import jsonschema
import pytest

from airflow.serialization.lang_sdk.encoders import _get_envelope_model, build_timetable

from tests_common.test_utils.paths import AIRFLOW_ROOT_PATH

GENERATOR = AIRFLOW_ROOT_PATH / "scripts" / "ci" / "prek" / "generate_lang_sdk_timetable_snapshot.py"
SNAPSHOT = AIRFLOW_ROOT_PATH.joinpath(
    "airflow-core", "src", "airflow", "serialization", "lang_sdk", "timetable_params.json"
)

snapshot = json.loads(SNAPSHOT.read_text())


@pytest.fixture
def generator(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    # The script sets _AIRFLOW__AS_LIBRARY when it is loaded, which must not outlive the test.
    monkeypatch.setenv("_AIRFLOW__AS_LIBRARY", "1")
    spec = importlib.util.spec_from_file_location("generate_lang_sdk_timetable_snapshot", GENERATOR)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestSnapshotFile:
    def test_is_what_the_generator_writes(self, generator):
        assert SNAPSHOT.read_text() == generator.render(), (
            "lang_sdk/timetable_params.json is stale: run "
            "`prek run generate-lang-sdk-timetable-snapshot --all-files`"
        )

    def test_is_sorted_by_import_path(self):
        assert list(snapshot) == sorted(snapshot)

    def test_lists_the_time_based_built_ins_only(self):
        assert set(snapshot) == {
            "airflow.timetables.events.EventsTimetable",
            "airflow.timetables.interval.CronDataIntervalTimetable",
            "airflow.timetables.interval.DeltaDataIntervalTimetable",
            "airflow.timetables.simple.ContinuousTimetable",
            "airflow.timetables.simple.NullTimetable",
            "airflow.timetables.simple.OnceTimetable",
            "airflow.timetables.simple.PartitionedAtRuntime",
            "airflow.timetables.trigger.CronPartitionTimetable",
            "airflow.timetables.trigger.CronTriggerTimetable",
            "airflow.timetables.trigger.DeltaTriggerTimetable",
            "airflow.timetables.trigger.MultipleCronTriggerTimetable",
        }


class TestSnapshotShape:
    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_each_entry_is_the_schema_of_a_closed_object(self, path):
        schema = snapshot[path]

        jsonschema.Draft202012Validator.check_schema(schema)
        assert schema["type"] == "object"
        assert schema["additionalProperties"] is False
        assert set(schema.get("required", [])) <= set(schema["properties"])

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_no_argument_allows_null(self, path):
        assert '"null"' not in json.dumps(snapshot[path])

    def test_varargs_are_a_non_empty_list_under_the_name_of_the_parameter(self):
        crons = snapshot["airflow.timetables.trigger.MultipleCronTriggerTimetable"]["properties"]["crons"]

        assert crons == {"items": {"type": "string"}, "minItems": 1, "type": "array"}

    def test_a_value_form_shows_what_the_sdk_sends(self):
        properties = snapshot["airflow.timetables.trigger.CronTriggerTimetable"]["properties"]

        assert properties["timezone"] == {"description": "A timezone name", "type": "string"}
        assert properties["run_immediately"] == {
            "anyOf": [{"type": "boolean"}, {"description": "A duration in seconds", "type": "number"}],
            "description": "A boolean, or a duration in seconds",
        }

    def test_events_presorted_is_not_listed(self):
        assert "presorted" not in snapshot["airflow.timetables.events.EventsTimetable"]["properties"]

    @pytest.mark.parametrize(
        ("path", "required"),
        [
            ("airflow.timetables.trigger.CronTriggerTimetable", ["expression", "timezone"]),
            ("airflow.timetables.trigger.CronPartitionTimetable", ["cron", "timezone"]),
            ("airflow.timetables.simple.OnceTimetable", []),
        ],
    )
    def test_required_follows_the_constructor(self, path, required):
        assert snapshot[path].get("required", []) == required


class TestClassesWithoutJsonForm:
    def test_a_class_with_var_keyword_cannot_be_sent(self):
        class Takes:
            def __init__(self, **options):
                pass

        assert _get_envelope_model(Takes) is None

    def test_a_class_with_a_parameter_of_an_unknown_type_cannot_be_sent(self):
        class Unknown:
            pass

        class Takes:
            def __init__(self, value: Unknown):
                pass

        assert _get_envelope_model(Takes) is None


VALUES: dict[str, Any] = {
    "cron": "0 3 * * *",
    "crons": ["0 3 * * *", "30 4 * * *"],
    "delta": 3600,
    "description": "events",
    "event_dates": ["2026-03-01T00:00:00+00:00"],
    "expression": "0 3 * * *",
    "interval": 3600,
    "key_format": "%Y-%m-%d",
    "restrict_to_events": True,
    "run_immediately": True,
    "run_offset": 1,
    "timezone": "Europe/Amsterdam",
}
"""A value that the builders accept for each argument."""


def construct(path: str, kwargs: dict[str, Any]) -> Any:
    """Build the class at *path* from *kwargs* the way the Dag processor does."""
    return build_timetable({"timetable": {"__type": path, "__kwargs": kwargs}})


def build_all_kwargs(path: str) -> dict[str, Any]:
    return {name: VALUES[name] for name in snapshot[path]["properties"]}


def build_required_kwargs(path: str) -> dict[str, Any]:
    return {name: VALUES[name] for name in snapshot[path].get("required", [])}


class TestBuildersMatchTheSnapshot:
    """Each builder takes the arguments that the snapshot lists, and no others."""

    @pytest.mark.parametrize(
        ("path", "overrides"),
        [
            *(pytest.param(path, {}, id=path) for path in sorted(snapshot)),
            *(
                pytest.param(path, {"run_immediately": 3600}, id=f"{path}-duration")
                for path in sorted(snapshot)
                if "run_immediately" in snapshot[path]["properties"]
            ),
        ],
    )
    def test_every_listed_argument_is_accepted(self, path, overrides):
        kwargs = {**build_all_kwargs(path), **overrides}

        jsonschema.validate(kwargs, snapshot[path])
        assert construct(path, kwargs) is not None

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_the_required_arguments_are_enough(self, path):
        assert construct(path, build_required_kwargs(path)) is not None

    @pytest.mark.parametrize(
        ("path", "name"),
        [
            pytest.param(path, name, id=f"{path.rsplit('.', 1)[1]}.{name}")
            for path in sorted(snapshot)
            for name in snapshot[path].get("required", [])
        ],
    )
    def test_a_missing_required_argument_is_an_error(self, path, name):
        kwargs = build_all_kwargs(path)
        del kwargs[name]

        with pytest.raises(ValueError, match=re.escape(f"/timetable/__kwargs/{name}: Field required")):
            construct(path, kwargs)

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_an_unlisted_argument_is_an_error(self, path):
        kwargs = build_required_kwargs(path)
        kwargs["not_a_parameter"] = 1

        with pytest.raises(ValueError, match="/timetable/__kwargs/not_a_parameter: Extra inputs"):
            construct(path, kwargs)

    def test_events_presorted_is_an_error(self):
        path = "airflow.timetables.events.EventsTimetable"
        kwargs = {**build_required_kwargs(path), "presorted": True}

        with pytest.raises(ValueError, match=re.escape("/timetable/__kwargs/presorted: Extra inputs")):
            construct(path, kwargs)

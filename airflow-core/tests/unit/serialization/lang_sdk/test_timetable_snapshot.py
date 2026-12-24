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
"""The snapshot of the parameters a language SDK can send for a built-in timetable."""

from __future__ import annotations

import importlib.util
import json
import re
from types import ModuleType
from typing import Any

import pytest

from airflow.serialization.lang_sdk.encoders import build_timetable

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


class TestSnapshotShape:
    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_params_are_described_completely(self, path):
        names = []
        for param in snapshot[path]["params"]:
            assert set(param) - {"sent"} == {"name", "kind", "required"}
            assert param["kind"] in {"keyword", "positional", "varargs"}
            assert isinstance(param["required"], bool)
            if "sent" in param:
                assert param["sent"] is False
            names.append(param["name"])
        assert len(names) == len(set(names))

    def test_varargs_are_sent_as_a_list_under_a_fixed_key(self):
        assert {path: entry["varargsKey"] for path, entry in snapshot.items() if "varargsKey" in entry} == {
            "airflow.timetables.trigger.MultipleCronTriggerTimetable": "crons"
        }
        entry = snapshot["airflow.timetables.trigger.MultipleCronTriggerTimetable"]
        assert [p for p in entry["params"] if p["kind"] == "varargs"] == [
            {"name": "crons", "kind": "varargs", "required": True}
        ]

    def test_events_presorted_is_not_sent(self):
        not_sent = {
            (path, param["name"])
            for path, entry in snapshot.items()
            for param in entry["params"]
            if param.get("sent") is False
        }
        assert not_sent == {("airflow.timetables.events.EventsTimetable", "presorted")}

    @pytest.mark.parametrize(
        ("path", "required"),
        [
            ("airflow.timetables.trigger.CronTriggerTimetable", ["expression", "timezone"]),
            ("airflow.timetables.trigger.CronPartitionTimetable", ["cron", "timezone"]),
            ("airflow.timetables.simple.OnceTimetable", []),
        ],
    )
    def test_required_follows_the_constructor(self, path, required):
        assert [p["name"] for p in snapshot[path]["params"] if p["required"]] == required


class TestGeneratorRefusals:
    def test_a_class_with_var_keyword_cannot_be_sent(self, generator):
        class Takes:
            def __init__(self, **options):
                pass

        with pytest.raises(ValueError, match=r"takes \*\*options"):
            generator.describe(Takes)

    def test_a_default_is_not_required(self, generator):
        class Takes:
            def __init__(self, a, b=1, *, c, d=2):
                pass

        assert generator.describe(Takes) == {
            "params": [
                {"name": "a", "kind": "positional", "required": True},
                {"name": "b", "kind": "positional", "required": False},
                {"name": "c", "kind": "keyword", "required": True},
                {"name": "d", "kind": "keyword", "required": False},
            ]
        }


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


def sent(path: str) -> list[dict[str, Any]]:
    return [param for param in snapshot[path]["params"] if param.get("sent", True)]


class TestBuildersMatchTheSnapshot:
    """Each builder takes the parameters that the snapshot lists, and no others."""

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_every_listed_parameter_is_accepted(self, path):
        kwargs = {param["name"]: VALUES[param["name"]] for param in sent(path)}

        assert construct(path, kwargs) is not None

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_the_required_parameters_are_enough(self, path):
        kwargs = {param["name"]: VALUES[param["name"]] for param in sent(path) if param["required"]}

        assert construct(path, kwargs) is not None

    @pytest.mark.parametrize(
        ("path", "name"),
        [
            pytest.param(path, param["name"], id=f"{path.rsplit('.', 1)[1]}.{param['name']}")
            for path in sorted(snapshot)
            for param in sent(path)
            if param["required"]
        ],
    )
    def test_a_missing_required_parameter_is_an_error(self, path, name):
        kwargs = {param["name"]: VALUES[param["name"]] for param in sent(path)}
        del kwargs[name]

        with pytest.raises(ValueError, match=re.escape(f"/timetable/__kwargs/{name}: Field required")):
            construct(path, kwargs)

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_an_unlisted_parameter_is_an_error(self, path):
        kwargs = {param["name"]: VALUES[param["name"]] for param in sent(path) if param["required"]}
        kwargs["not_a_parameter"] = 1

        with pytest.raises(ValueError, match="/timetable/__kwargs/not_a_parameter: Extra inputs"):
            construct(path, kwargs)

    @pytest.mark.parametrize(
        ("path", "name"),
        [
            pytest.param(path, param["name"], id=f"{path.rsplit('.', 1)[1]}.{param['name']}")
            for path in sorted(snapshot)
            for param in snapshot[path]["params"]
            if param.get("sent") is False
        ],
    )
    def test_a_parameter_that_is_not_sent_is_an_error(self, path, name):
        kwargs = {param["name"]: VALUES[param["name"]] for param in sent(path) if param["required"]}
        kwargs[name] = True

        with pytest.raises(ValueError, match=re.escape(f"/timetable/__kwargs/{name}: Extra inputs")):
            construct(path, kwargs)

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
"""The snapshot of the arguments a language SDK can send for a built-in timetable or partition mapper."""

from __future__ import annotations

import importlib.util
import json
import re
from types import ModuleType
from typing import Any

import jsonschema
import pytest

from airflow.sdk import Asset
from airflow.serialization.encoders import (
    encode_asset_like,
    get_builtin_partition_mapper_classes,
    get_builtin_timetable_classes,
    get_builtin_wait_policy_classes,
    get_builtin_window_classes,
)
from airflow.serialization.lang_sdk.encoders import _get_envelope_model, build_timetable

from tests_common.test_utils.paths import AIRFLOW_ROOT_PATH

GENERATOR = AIRFLOW_ROOT_PATH / "scripts" / "ci" / "prek" / "generate_lang_sdk_timetable_snapshot.py"
SNAPSHOT = AIRFLOW_ROOT_PATH.joinpath(
    "airflow-core", "src", "airflow", "serialization", "lang_sdk", "timetable_params.json"
)

TIMETABLES = set(get_builtin_timetable_classes())
MAPPERS = set(get_builtin_partition_mapper_classes())
WINDOWS = set(get_builtin_window_classes())
WAIT_POLICIES = set(get_builtin_wait_policy_classes())
PARTITIONED_ASSET = "airflow.timetables.simple.PartitionedAssetTimetable"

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

    def test_lists_every_built_in_and_nothing_else(self):
        assert set(snapshot) == TIMETABLES | MAPPERS | WINDOWS | WAIT_POLICIES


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

    @pytest.mark.parametrize(
        ("path", "name", "min_items"),
        [
            ("airflow.partition_mappers.chain.ChainMapper", "mappers", 2),
            ("airflow.partition_mappers.product.ProductMapper", "mappers", 2),
            ("airflow.timetables.trigger.MultipleCronTriggerTimetable", "crons", 1),
        ],
    )
    def test_varargs_are_a_non_empty_list_under_the_name_of_the_parameter(self, path, name, min_items):
        varargs = snapshot[path]["properties"][name]

        assert varargs["type"] == "array"
        assert varargs["minItems"] == min_items

    def test_the_positional_only_mappers_are_folded_into_the_list(self):
        properties = snapshot["airflow.partition_mappers.chain.ChainMapper"]["properties"]

        assert list(properties) == ["mappers", "max_downstream_keys"]

    def test_the_partitioned_asset_timetable_takes_the_names_an_sdk_writes(self):
        properties = snapshot[PARTITIONED_ASSET]["properties"]

        assert list(properties) == ["assets", "mappers", "default_mapper", "batch_asset_events"]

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
            ("airflow.timetables.assets.AssetOrTimeSchedule", ["assets", "timetable"]),
            ("airflow.partition_mappers.base.RollupMapper", ["upstream_mapper", "window"]),
            ("airflow.partition_mappers.wait_policy.MinimumCount", ["n"]),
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


ASSET = encode_asset_like(Asset("orders"))
ONCE = {"__type": "airflow.timetables.simple.OnceTimetable", "__kwargs": {}}
DAY_MAPPER = {"__type": "airflow.partition_mappers.temporal.StartOfDayMapper", "__kwargs": {}}
IDENTITY = {"__type": "airflow.partition_mappers.identity.IdentityMapper", "__kwargs": {}}
DAY_WINDOW = {"__type": "airflow.partition_mappers.window.DayWindow", "__kwargs": {}}
MINIMUM_COUNT = {"__type": "airflow.partition_mappers.wait_policy.MinimumCount", "__kwargs": {"n": 1}}

VALUES: dict[str, Any] = {
    "allowed_keys": ["eu", "us"],
    "assets": ASSET,
    "batch_asset_events": True,
    "cron": "0 3 * * *",
    "crons": ["0 3 * * *", "30 4 * * *"],
    "default_mapper": IDENTITY,
    "delimiter": "|",
    "delta": 3600,
    "description": "events",
    "direction": "backward",
    "downstream_key": "all",
    "downstream_mapper": IDENTITY,
    "event_dates": ["2026-03-01T00:00:00+00:00"],
    "expression": "0 3 * * *",
    "input_format": "%Y-%m-%d",
    "interval": 3600,
    "key_format": "%Y-%m-%d",
    "max_downstream_keys": 5,
    "n": 2,
    "output_format": "%Y",
    "restrict_to_events": True,
    "run_immediately": True,
    "run_offset": 1,
    "segments": ["a", "b"],
    "timetable": ONCE,
    "timezone": "Europe/Amsterdam",
    "upstream_mapper": DAY_MAPPER,
    "wait_policy": MINIMUM_COUNT,
    "window": DAY_WINDOW,
}
"""A value that the builders accept for each argument, except ``mappers``."""


def get_value(path: str, name: str) -> Any:
    """Return a value that the builder of *path* accepts for its argument *name*."""
    if name == "mappers":
        return [[ASSET, IDENTITY]] if path == PARTITIONED_ASSET else [IDENTITY, DAY_MAPPER]
    return VALUES[name]


def construct(path: str, kwargs: dict[str, Any]) -> Any:
    """Build the class at *path* from *kwargs* the way the Dag processor does."""
    envelope = {"__type": path, "__kwargs": kwargs}
    if path in TIMETABLES:
        return build_timetable({"timetable": envelope})
    # A partition mapper is only built inside the timetable that takes it, and a window or a wait policy inside
    # the mapper that takes it. A segment window needs an upstream mapper that decodes to a string.
    if path not in MAPPERS:
        rollup = {
            "upstream_mapper": IDENTITY if path.endswith(".SegmentWindow") else DAY_MAPPER,
            "window": envelope if path in WINDOWS else DAY_WINDOW,
        }
        if path in WAIT_POLICIES:
            rollup["wait_policy"] = envelope
        envelope = {"__type": "airflow.partition_mappers.base.RollupMapper", "__kwargs": rollup}
    return construct(PARTITIONED_ASSET, {"assets": ASSET, "default_mapper": envelope})


def build_all_kwargs(path: str) -> dict[str, Any]:
    return {name: get_value(path, name) for name in snapshot[path]["properties"]}


def build_required_kwargs(path: str) -> dict[str, Any]:
    return {name: get_value(path, name) for name in snapshot[path].get("required", [])}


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

        with pytest.raises(ValueError, match=re.escape(f"/__kwargs/{name}: Field required")):
            construct(path, kwargs)

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_an_unlisted_argument_is_an_error(self, path):
        kwargs = build_required_kwargs(path)
        kwargs["not_a_parameter"] = 1

        with pytest.raises(ValueError, match="/__kwargs/not_a_parameter: Extra inputs"):
            construct(path, kwargs)

    def test_events_presorted_is_an_error(self):
        path = "airflow.timetables.events.EventsTimetable"
        kwargs = {**build_required_kwargs(path), "presorted": True}

        with pytest.raises(ValueError, match=re.escape("/timetable/__kwargs/presorted: Extra inputs")):
            construct(path, kwargs)

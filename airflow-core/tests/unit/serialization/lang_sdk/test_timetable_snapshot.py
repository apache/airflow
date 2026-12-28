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
"""The snapshot of the parameters a language SDK can send for a built-in timetable or partition mapper."""

from __future__ import annotations

import importlib.util
import json
import re
from types import ModuleType
from typing import Any

import pytest

from airflow.sdk import Asset
from airflow.serialization.encoders import _Serializer, encode_asset_like
from airflow.serialization.lang_sdk.encoders import build_timetable

from tests_common.test_utils.paths import AIRFLOW_ROOT_PATH

GENERATOR = AIRFLOW_ROOT_PATH / "scripts" / "ci" / "prek" / "generate_lang_sdk_timetable_snapshot.py"
SNAPSHOT = AIRFLOW_ROOT_PATH.joinpath(
    "airflow-core", "src", "airflow", "serialization", "lang_sdk", "timetable_params.json"
)

TIMETABLES = set(_Serializer.BUILTIN_TIMETABLES.values())
WINDOWS = set(_Serializer.BUILTIN_WINDOWS.values())
WAIT_POLICIES = set(_Serializer.BUILTIN_WAIT_POLICIES.values())
MAPPERS = set(_Serializer.BUILTIN_PARTITION_MAPPERS.values())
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

    def test_lists_every_built_in_and_nothing_else(self):
        assert set(snapshot) == TIMETABLES | MAPPERS | WINDOWS | WAIT_POLICIES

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

    @pytest.mark.parametrize(
        ("path", "key"),
        [
            ("airflow.partition_mappers.chain.ChainMapper", "mappers"),
            ("airflow.partition_mappers.product.ProductMapper", "mappers"),
            ("airflow.timetables.trigger.MultipleCronTriggerTimetable", "crons"),
        ],
    )
    def test_varargs_are_sent_as_a_list_under_a_fixed_key(self, path, key):
        entry = snapshot[path]
        assert entry["varargsKey"] == key
        assert [p for p in entry["params"] if p["kind"] == "varargs"] == [
            {"name": key, "kind": "varargs", "required": True}
        ]

    def test_only_the_classes_with_varargs_have_a_key(self):
        assert {path for path, entry in snapshot.items() if "varargsKey" in entry} == {
            "airflow.partition_mappers.chain.ChainMapper",
            "airflow.partition_mappers.product.ProductMapper",
            "airflow.timetables.trigger.MultipleCronTriggerTimetable",
        }

    def test_the_positional_only_mappers_are_folded_into_the_list(self):
        names = [p["name"] for p in snapshot["airflow.partition_mappers.chain.ChainMapper"]["params"]]
        assert names == ["mappers", "max_downstream_keys"]

    def test_the_partitioned_asset_timetable_takes_the_names_an_sdk_writes(self):
        names = [p["name"] for p in snapshot[PARTITIONED_ASSET]["params"]]
        assert names == ["assets", "mappers", "default_mapper", "batch_asset_events"]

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
            ("airflow.timetables.assets.AssetOrTimeSchedule", ["assets", "timetable"]),
            ("airflow.partition_mappers.base.RollupMapper", ["upstream_mapper", "window"]),
            ("airflow.partition_mappers.wait_policy.MinimumCount", ["n"]),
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


ASSET = encode_asset_like(Asset("orders"))
ONCE = {"__type": "airflow.timetables.simple.OnceTimetable", "__kwargs": {}}
DAY_MAPPER = {"__type": "airflow.partition_mappers.temporal.StartOfDayMapper", "__kwargs": {}}
IDENTITY = {"__type": "airflow.partition_mappers.identity.IdentityMapper", "__kwargs": {}}
DAY_WINDOW = {"__type": "airflow.partition_mappers.window.DayWindow", "__kwargs": {}}
MINIMUM_COUNT = {"__type": "airflow.partition_mappers.wait_policy.MinimumCount", "__kwargs": {"n": 1}}


def a_value(path: str, name: str) -> Any:
    """Return a value that the builder of *path* accepts for its argument *name*."""
    if name == "mappers":
        if path == PARTITIONED_ASSET:
            return [[ASSET, IDENTITY]]
        return [IDENTITY, DAY_MAPPER]
    values: dict[str, Any] = {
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
    return values[name]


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


def sent(path: str) -> list[dict[str, Any]]:
    return [param for param in snapshot[path]["params"] if param.get("sent", True)]


class TestBuildersMatchTheSnapshot:
    """Each builder takes the parameters that the snapshot lists, and no others."""

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_every_listed_parameter_is_accepted(self, path):
        kwargs = {param["name"]: a_value(path, param["name"]) for param in sent(path)}

        assert construct(path, kwargs) is not None

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_the_required_parameters_are_enough(self, path):
        kwargs = {param["name"]: a_value(path, param["name"]) for param in sent(path) if param["required"]}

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
        kwargs = {param["name"]: a_value(path, param["name"]) for param in sent(path)}
        del kwargs[name]

        with pytest.raises(ValueError, match=re.escape(f"/__kwargs/{name}: Field required")):
            construct(path, kwargs)

    @pytest.mark.parametrize("path", sorted(snapshot))
    def test_an_unlisted_parameter_is_an_error(self, path):
        kwargs = {param["name"]: a_value(path, param["name"]) for param in sent(path) if param["required"]}
        kwargs["not_a_parameter"] = 1

        with pytest.raises(ValueError, match="/__kwargs/not_a_parameter: Extra inputs"):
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
        kwargs = {param["name"]: a_value(path, param["name"]) for param in sent(path) if param["required"]}
        kwargs[name] = True

        with pytest.raises(ValueError, match=re.escape(f"/__kwargs/{name}: Extra inputs")):
            construct(path, kwargs)

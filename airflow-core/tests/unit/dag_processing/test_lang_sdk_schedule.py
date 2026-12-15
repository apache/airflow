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
"""How the parts of the schedule that a language SDK writes are found."""

from __future__ import annotations

import inspect
from typing import Any

import pytest

from airflow.dag_processing.post_parse.schedule import (
    _NESTED_MAPPERS,
    find_plugin_timetable,
    iter_plugin_mappers,
)
from airflow.serialization.encoders import _Serializer

PARTITIONED = "airflow.timetables.simple.PartitionedAssetTimetable"
MAPPERS = "airflow.partition_mappers."
ASSET_OR_TIME = "airflow.timetables.assets.AssetOrTimeSchedule"
PLUGIN = {"__type": "my.Timetable", "__kwargs": {"cron": "@daily"}}
IDENTITY = {"__type": f"{MAPPERS}identity.IdentityMapper", "__kwargs": {}}
DAY = {"__type": f"{MAPPERS}temporal.StartOfDayMapper", "__kwargs": {}}
DEFAULT = "/timetable/__kwargs/default_mapper"


def _env(path: str, **kwargs: Any) -> dict[str, Any]:
    return {"__type": path, "__kwargs": kwargs}


def _dag(**kwargs: Any) -> dict[str, Any]:
    return {"timetable": _env(PARTITIONED, **kwargs)}


class TestFindPluginTimetable:
    @pytest.mark.parametrize(
        ("timetable", "location"),
        [
            pytest.param(PLUGIN, "/timetable", id="the schedule"),
            pytest.param(
                _env(ASSET_OR_TIME, assets={}, timetable=PLUGIN),
                "/timetable/__kwargs/timetable",
                id="combined with assets",
            ),
        ],
    )
    def test_a_timetable_that_is_not_a_built_in_is_found_where_it_sits(self, timetable, location):
        found = find_plugin_timetable({"timetable": timetable})

        assert found == (location, PLUGIN)
        # The envelope in the Dag, not a copy, since a step replaces it in place.
        assert found[1] is PLUGIN

    @pytest.mark.parametrize(
        "timetable",
        [
            pytest.param("@daily", id="string"),
            pytest.param(None, id="null"),
            pytest.param({"__type": "my.Timetable", "__var": {}}, id="stored form"),
            pytest.param(_env("airflow.timetables.simple.OnceTimetable"), id="built-in"),
            pytest.param(_env(ASSET_OR_TIME, assets={}), id="nothing combined with assets"),
            pytest.param({"__type": ASSET_OR_TIME, "__kwargs": []}, id="arguments not an object"),
        ],
    )
    def test_any_other_schedule_has_none(self, timetable):
        assert find_plugin_timetable({"timetable": timetable}) is None


class TestIterPluginMappers:
    def test_a_mapper_that_is_not_a_built_in_is_found_at_any_depth(self):
        nested = _env(
            f"{MAPPERS}temporal.FanOutMapper",
            upstream_mapper=_env("my.Upstream"),
            window=_env(f"{MAPPERS}window.WeekWindow"),
            downstream_mapper=_env("my.Downstream", n=1),
        )
        chain = _env(f"{MAPPERS}chain.ChainMapper", mappers=[_env("my.First"), IDENTITY, nested])

        found = list(iter_plugin_mappers(_dag(default_mapper=_env("my.Default"), mappers=[[{}, chain]])))

        pair = "/timetable/__kwargs/mappers/0/1/__kwargs/mappers"
        assert [(location, envelope["__type"]) for location, envelope in found] == [
            (DEFAULT, "my.Default"),
            (f"{pair}/0", "my.First"),
            (f"{pair}/2/__kwargs/upstream_mapper", "my.Upstream"),
            (f"{pair}/2/__kwargs/downstream_mapper", "my.Downstream"),
        ]

    @pytest.mark.parametrize(
        "mapper",
        [
            pytest.param(IDENTITY, id="built-in"),
            pytest.param({"__type": "my.Mapper", "__var": {}}, id="stored form"),
            pytest.param(
                {"__type": f"{MAPPERS}chain.ChainMapper", "__kwargs": []}, id="arguments not an object"
            ),
            pytest.param(_env(f"{MAPPERS}chain.ChainMapper", mappers="a"), id="mappers not a list"),
            pytest.param(
                _env(f"{MAPPERS}base.RollupMapper", upstream_mapper=DAY, window=_env("my.Window")),
                id="window of a plugin, which only the build refuses",
            ),
        ],
    )
    def test_a_mapper_without_one_of_a_plugin_has_none(self, mapper):
        assert list(iter_plugin_mappers(_dag(default_mapper=mapper))) == []

    @pytest.mark.parametrize(
        "timetable",
        [
            pytest.param("@daily", id="string"),
            pytest.param(None, id="null"),
            pytest.param({"__type": PARTITIONED, "__var": {"default_mapper": PLUGIN}}, id="stored form"),
            pytest.param(_env("my_plugin.MyTimetable", default_mapper=PLUGIN), id="other timetable"),
            pytest.param({"__type": PARTITIONED, "__kwargs": []}, id="arguments not an object"),
            pytest.param(_env(PARTITIONED, assets={}), id="no mappers"),
            pytest.param(_env(PARTITIONED, default_mapper="a", mappers={"a": 1}), id="mappers not a list"),
            pytest.param(_env(PARTITIONED, mappers=["a", [{"name": "a"}], [{}, "b"]]), id="not pairs"),
        ],
    )
    def test_a_schedule_without_mappers_in_the_sdk_form_has_none(self, timetable):
        assert list(iter_plugin_mappers({"timetable": timetable})) == []

    def test_the_envelope_is_the_one_in_the_dag(self):
        # Not a copy, since a step replaces it in place.
        [(_, found)] = iter_plugin_mappers(_dag(default_mapper=PLUGIN))

        assert found is PLUGIN

    def test_every_parameter_of_a_built_in_that_takes_a_mapper_is_searched(self):
        nested = {
            param.name
            for cls in _Serializer.BUILTIN_PARTITION_MAPPERS
            for param in inspect.signature(cls).parameters.values()
            if "PartitionMapper" in str(param.annotation) and param.kind is not param.POSITIONAL_ONLY
        }

        assert nested == {*_NESTED_MAPPERS, "mappers"}

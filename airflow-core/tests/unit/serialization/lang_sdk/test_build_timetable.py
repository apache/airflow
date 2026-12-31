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
"""How the timetable of a Dag is built from the ``schedule`` that a language SDK writes."""

from __future__ import annotations

import datetime
import re
from typing import Any
from unittest.mock import patch

import pendulum
import pytest

from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.example_dags.plugins.custom_partition_timetable import ScheduledRuntimePartitionTimetable
from airflow.exceptions import AirflowTimetableInvalid
from airflow.partition_mappers.base import PartitionMapper as CorePartitionMapper
from airflow.providers.standard.triggers.file import FileDeleteTrigger
from airflow.sdk import (
    Asset,
    AssetAlias,
    AssetAll,
    AssetAndTimeSchedule,
    AssetOrTimeSchedule,
    AssetWatcher,
    CronDataIntervalTimetable,
    CronTriggerTimetable,
    DayWindow,
    DeltaDataIntervalTimetable,
    DeltaTriggerTimetable,
    EventsTimetable,
    IdentityMapper,
    MultipleCronTriggerTimetable,
    PartitionedAssetTimetable,
    RollupMapper,
    StartOfDayMapper,
    StartOfHourMapper,
)
from airflow.sdk.definitions.timetables.assets import AssetTriggeredTimetable, PartitionedAtRuntime
from airflow.sdk.definitions.timetables.simple import ContinuousTimetable, NullTimetable, OnceTimetable
from airflow.sdk.definitions.timetables.trigger import CronPartitionTimetable
from airflow.serialization.encoders import (
    _Serializer,
    encode_asset_like,
    encode_partition_mapper,
    encode_timetable,
    get_builtin_partition_mapper_classes,
    get_builtin_timetable_classes,
    get_builtin_wait_policy_classes,
    get_builtin_window_classes,
)
from airflow.serialization.lang_sdk.encoders import _takes_assets, build_timetable
from airflow.serialization.lang_sdk.helpers import is_stored_form

from tests_common.test_utils.config import conf_vars

PATHS = _Serializer.BUILTIN_TIMETABLES
UTC = pendulum.timezone("UTC")
PLUGIN = "airflow.example_dags.plugins.custom_partition_timetable.ScheduledRuntimePartitionTimetable"
PLUGIN_MAPPER = "airflow.example_dags.plugins.custom_partition_mapper.PrefixStripMapper"


def env(cls: type | str, **kwargs: Any) -> dict[str, Any]:
    """Return what an SDK writes for the constructor *cls* called with *kwargs*."""
    return {"__type": PATHS[cls] if isinstance(cls, type) else cls, "__kwargs": kwargs}


def asset(name: str, **kwargs: Any) -> dict[str, Any]:
    return encode_asset_like(Asset(name, **kwargs))


def build(schedule: Any, *, timezone: Any = "UTC") -> Any:
    return build_timetable({"dag_id": "scheduled", "timetable": schedule, "timezone": timezone})


def stored(schedule: Any, **kwargs: Any) -> dict[str, Any]:
    return encode_timetable(build(schedule, **kwargs))


EVENT_DATES = ["2026-03-02T10:00:00+02:00", "2026-03-01T00:00:00Z", "2026-03-01T00:00:00.500-05:00"]

TIME_BASED_CASES = [
    pytest.param(
        env(CronTriggerTimetable, expression="0 5 * * *", timezone="Europe/Amsterdam"),
        CronTriggerTimetable("0 5 * * *", "Europe/Amsterdam"),
        id="cron trigger",
    ),
    pytest.param(
        env(
            CronTriggerTimetable,
            expression="@daily",
            timezone="UTC",
            interval=3600,
            run_immediately=True,
        ),
        CronTriggerTimetable("@daily", "UTC", interval=datetime.timedelta(hours=1), run_immediately=True),
        id="cron trigger with interval and preset",
    ),
    pytest.param(
        env(CronTriggerTimetable, expression="*/5 * * * *", timezone="UTC", run_immediately=90.5),
        CronTriggerTimetable("*/5 * * * *", "UTC", run_immediately=datetime.timedelta(seconds=90.5)),
        id="cron trigger run immediately within a duration",
    ),
    pytest.param(
        env(CronTriggerTimetable, expression="@hourly", timezone="UTC", interval=None, run_immediately=None),
        CronTriggerTimetable("@hourly", "UTC"),
        id="cron trigger with null arguments",
    ),
    pytest.param(
        env(CronDataIntervalTimetable, expression="@weekly", timezone="Asia/Tokyo"),
        CronDataIntervalTimetable("@weekly", "Asia/Tokyo"),
        id="cron data interval",
    ),
    pytest.param(
        env(
            CronPartitionTimetable,
            cron="0 * * * *",
            timezone="UTC",
            run_offset=-1,
            run_immediately=False,
            key_format="%Y-%m-%d",
        ),
        CronPartitionTimetable("0 * * * *", timezone="UTC", run_offset=-1, key_format="%Y-%m-%d"),
        id="cron partition",
    ),
    pytest.param(
        env(CronPartitionTimetable, cron="0 * * * *", timezone="UTC"),
        CronPartitionTimetable("0 * * * *", timezone="UTC"),
        id="cron partition defaults",
    ),
    pytest.param(
        env(
            MultipleCronTriggerTimetable,
            crons=["0 1 * * *", "@daily"],
            timezone="UTC",
            interval=60,
            run_immediately=True,
        ),
        MultipleCronTriggerTimetable(
            "0 1 * * *",
            "@daily",
            timezone="UTC",
            interval=datetime.timedelta(minutes=1),
            run_immediately=True,
        ),
        id="multiple crons",
    ),
    pytest.param(
        env(DeltaDataIntervalTimetable, delta=86400),
        DeltaDataIntervalTimetable(datetime.timedelta(days=1)),
        id="delta data interval",
    ),
    pytest.param(
        env(DeltaTriggerTimetable, delta=1800, interval=600),
        DeltaTriggerTimetable(datetime.timedelta(minutes=30), interval=datetime.timedelta(minutes=10)),
        id="delta trigger",
    ),
    pytest.param(
        env(DeltaTriggerTimetable, delta=0.5),
        DeltaTriggerTimetable(datetime.timedelta(seconds=0.5)),
        id="delta trigger with a fraction of a second",
    ),
    pytest.param(
        env(EventsTimetable, event_dates=EVENT_DATES, restrict_to_events=True, description="Matches"),
        EventsTimetable(
            [pendulum.instance(datetime.datetime.fromisoformat(date)) for date in EVENT_DATES],
            restrict_to_events=True,
            description="Matches",
        ),
        id="events",
    ),
    pytest.param(env(EventsTimetable, event_dates=[]), EventsTimetable([]), id="no events"),
    pytest.param(env(OnceTimetable), OnceTimetable(), id="once"),
    pytest.param(env(ContinuousTimetable), ContinuousTimetable(), id="continuous"),
    pytest.param(env(NullTimetable), NullTimetable(), id="null timetable"),
    pytest.param(env(PartitionedAtRuntime), PartitionedAtRuntime(), id="partitioned at runtime"),
    pytest.param({"__type": PATHS[OnceTimetable]}, OnceTimetable(), id="no arguments key"),
]


class TestBuildFromArguments:
    @pytest.mark.parametrize(("sent", "expected"), TIME_BASED_CASES)
    def test_a_built_in_is_stored_as_a_python_dag_stores_it(self, sent, expected):
        assert stored(sent) == encode_timetable(expected)

    def test_the_events_are_sorted_and_keep_their_offsets(self):
        timetable = build(env(EventsTimetable, event_dates=EVENT_DATES))

        assert [date.isoformat() for date in timetable.event_dates] == [
            "2026-03-01T00:00:00+00:00",
            "2026-03-01T00:00:00.500000-05:00",
            "2026-03-02T10:00:00+02:00",
        ]

    def test_every_time_based_built_in_has_a_case(self):
        covered = {case.values[0]["__type"] for case in TIME_BASED_CASES}

        takes_assets = {
            AssetTriggeredTimetable,
            AssetOrTimeSchedule,
            AssetAndTimeSchedule,
            PartitionedAssetTimetable,
        }
        assert {path for cls, path in PATHS.items() if cls not in takes_assets} == covered


class TestBuildAssetTimetable:
    A, B, C = asset("a"), asset("b"), asset("c")

    @pytest.mark.parametrize(
        ("sent", "expected"),
        [
            pytest.param(
                env(AssetTriggeredTimetable, assets=A), AssetTriggeredTimetable(Asset("a")), id="one asset"
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset_any", "objects": [A, B]}),
                AssetTriggeredTimetable(Asset("a") | Asset("b")),
                id="any",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset_all", "objects": [A, B]}),
                AssetTriggeredTimetable(Asset("a") & Asset("b")),
                id="all",
            ),
            pytest.param(
                env(
                    AssetTriggeredTimetable,
                    assets={
                        "__type": "asset_any",
                        "objects": [{"__type": "asset_all", "objects": [A, B]}, C],
                    },
                ),
                AssetTriggeredTimetable((Asset("a") & Asset("b")) | Asset("c")),
                id="nested",
            ),
            pytest.param(
                env(
                    AssetTriggeredTimetable,
                    assets={
                        "__type": "asset_any",
                        "objects": [
                            {"__type": "asset_alias", "name": "al", "group": "asset"},
                            {"__type": "asset_ref", "name": "ref"},
                            {"__type": "asset_ref", "uri": "ref://uri"},
                        ],
                    },
                ),
                AssetTriggeredTimetable(
                    AssetAlias("al") | Asset.ref(name="ref") | Asset.ref(uri="ref://uri")
                ),
                id="alias and references",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets=A, batch_asset_events=True),
                AssetTriggeredTimetable(Asset("a"), batch_asset_events=True),
                id="batch explicit",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets=asset("a", extra={"k": [1, {"n": None}]}, group="g")),
                AssetTriggeredTimetable(Asset("a", extra={"k": [1, {"n": None}]}, group="g")),
                id="group and extra",
            ),
            pytest.param(
                env(
                    AssetOrTimeSchedule,
                    assets=A,
                    timetable=env(CronTriggerTimetable, expression="@daily", timezone="UTC"),
                ),
                AssetOrTimeSchedule(assets=Asset("a"), timetable=CronTriggerTimetable("@daily", "UTC")),
                id="asset or time",
            ),
            pytest.param(
                env(
                    AssetOrTimeSchedule,
                    assets={"__type": "asset_all", "objects": [A, B]},
                    timetable=env(DeltaTriggerTimetable, delta=3600),
                    batch_asset_events=True,
                ),
                AssetOrTimeSchedule(
                    assets=Asset("a") & Asset("b"),
                    timetable=DeltaTriggerTimetable(datetime.timedelta(hours=1)),
                    batch_asset_events=True,
                ),
                id="asset or time with all and batching",
            ),
            pytest.param(
                env(
                    AssetAndTimeSchedule,
                    assets={"__type": "asset_all", "objects": [A, B]},
                    timetable=env(CronDataIntervalTimetable, expression="@hourly", timezone="UTC"),
                ),
                AssetAndTimeSchedule(
                    assets=Asset("a") & Asset("b"), timetable=CronDataIntervalTimetable("@hourly", "UTC")
                ),
                id="asset and time",
            ),
        ],
    )
    def test_a_timetable_with_assets_is_stored_as_a_python_dag_stores_it(self, sent, expected):
        assert stored(sent) == encode_timetable(expected)

    @pytest.mark.parametrize(
        ("assets", "expected_assets", "config", "batch"),
        [
            pytest.param(A, Asset("a"), "False", False, id="one asset"),
            pytest.param(A, Asset("a"), "True", True, id="one asset and the setting on"),
            pytest.param(
                {"__type": "asset_any", "objects": [A, B]}, Asset("a") | Asset("b"), "False", False, id="any"
            ),
            pytest.param(
                {"__type": "asset_all", "objects": [A, B]}, Asset("a") & Asset("b"), "False", True, id="all"
            ),
            pytest.param(
                {"__type": "asset_all", "objects": [A]}, AssetAll(Asset("a")), "False", False, id="all of one"
            ),
            pytest.param(
                {"__type": "asset_any", "objects": [{"__type": "asset_all", "objects": [A, B]}, C]},
                (Asset("a") & Asset("b")) | Asset("c"),
                "False",
                True,
                id="all nested in any",
            ),
        ],
    )
    def test_batching_defaults_as_it_does_for_a_python_dag(self, assets, expected_assets, config, batch):
        with conf_vars({("scheduler", "batch_asset_events"): config}):
            timetable = build(env(AssetTriggeredTimetable, assets=assets))

            assert timetable.batch_asset_events is batch
            assert stored(env(AssetTriggeredTimetable, assets=assets)) == encode_timetable(
                AssetTriggeredTimetable(expected_assets)
            )

    def test_batching_defaults_for_the_asset_and_time_timetables_too(self):
        cron = env(CronTriggerTimetable, expression="@daily", timezone="UTC")
        both = {"__type": "asset_all", "objects": [self.A, self.B]}

        assert build(env(AssetOrTimeSchedule, assets=both, timetable=cron)).batch_asset_events is True
        assert build(env(AssetOrTimeSchedule, assets=self.A, timetable=cron)).batch_asset_events is False

    @pytest.mark.parametrize(
        "sent",
        [
            pytest.param(
                env(
                    AssetTriggeredTimetable,
                    assets={"__type": "asset_all", "objects": [A, B]},
                    batch_asset_events=False,
                ),
                id="all",
            ),
            pytest.param(
                env(
                    AssetOrTimeSchedule,
                    assets={"__type": "asset_all", "objects": [A, B]},
                    timetable=env(OnceTimetable),
                    batch_asset_events=False,
                ),
                id="asset or time with all",
            ),
        ],
    )
    def test_no_batching_is_built_and_left_for_the_validation_to_refuse_where_python_refuses(self, sent):
        timetable = build(sent)

        assert timetable.batch_asset_events is False
        with pytest.raises(AirflowTimetableInvalid, match="Asset AND conditions require batch_asset_events"):
            timetable.validate()

    def test_a_watcher_keeps_the_trigger_an_earlier_step_built_for_it(self):
        watched = Asset(
            "incoming", watchers=[AssetWatcher(name="w", trigger=FileDeleteTrigger(filepath="/tmp/in"))]
        )

        sent = env(AssetTriggeredTimetable, assets=encode_asset_like(watched))

        assert sent["__kwargs"]["assets"]["watchers"][0]["trigger"]["classpath"].endswith("FileDeleteTrigger")
        assert stored(sent) == encode_timetable(AssetTriggeredTimetable(watched))

    def test_the_access_control_of_an_asset_is_kept(self):
        control = {"producer_teams": ["t"], "allow_global": False}
        sent = env(AssetTriggeredTimetable, assets={**self.A, "access_control": control})

        assert stored(sent)["__var"]["asset_condition"]["access_control"] == control


class TestBuildPartitionedAssetTimetable:
    A, B = asset("a"), asset("b")
    ROLLUP = RollupMapper(upstream_mapper=StartOfDayMapper(), window=DayWindow())

    @pytest.mark.parametrize(
        "write",
        [
            pytest.param(encode_partition_mapper, id="mappers that an earlier step stored"),
            pytest.param(
                lambda mapper: {"__type": _Serializer.BUILTIN_PARTITION_MAPPERS[type(mapper)]},
                id="mappers as an SDK writes them",
            ),
        ],
    )
    def test_the_mappers_are_the_ones_a_python_dag_has(self, write):
        sent = env(
            PartitionedAssetTimetable,
            assets={"__type": "asset_all", "objects": [self.A, self.B]},
            default_mapper=write(StartOfHourMapper()),
            mappers=[[self.B, write(StartOfDayMapper())]],
        )

        assert stored(sent) == encode_timetable(
            PartitionedAssetTimetable(
                assets=Asset("a") & Asset("b"),
                partition_mapper_config={Asset("b"): StartOfDayMapper()},
                default_partition_mapper=StartOfHourMapper(),
            )
        )

    def test_a_schedule_without_mappers_has_the_identity_mapper_for_every_asset(self):
        sent = env(PartitionedAssetTimetable, assets=self.A)

        assert stored(sent) == encode_timetable(PartitionedAssetTimetable(assets=Asset("a")))
        assert stored(sent)["__var"]["default_partition_mapper"] == encode_partition_mapper(IdentityMapper())

    def test_a_stored_mapper_is_the_one_of_core_or_of_the_plugin(self):
        with patch(
            "airflow.plugins_manager.get_partition_mapper_plugins",
            autospec=True,
            return_value={PLUGIN_MAPPER: PrefixStripMapper},
        ):
            sent = env(
                PartitionedAssetTimetable,
                assets=self.A,
                default_mapper=encode_partition_mapper(StartOfDayMapper()),
                mappers=[[self.A, encode_partition_mapper(PrefixStripMapper("eu", separator="/"))]],
            )
            timetable = build(sent)

        assert isinstance(timetable.default_partition_mapper, CorePartitionMapper)
        [(key, mapper)] = timetable.partition_mapper_config.items()
        assert key.name == "a"
        assert isinstance(mapper, PrefixStripMapper)
        assert (mapper.prefix, mapper.separator) == ("eu", "/")

    @pytest.mark.parametrize("config", ["False", "True"])
    def test_a_rollup_mapper_makes_the_timetable_batch_as_it_does_in_a_python_dag(self, config):
        sent = env(
            PartitionedAssetTimetable, assets=self.A, mappers=[[self.A, encode_partition_mapper(self.ROLLUP)]]
        )

        with conf_vars({("scheduler", "batch_asset_events"): config}):
            assert build(sent).batch_asset_events is True
            assert stored(sent) == encode_timetable(
                PartitionedAssetTimetable(
                    assets=Asset("a"), partition_mapper_config={Asset("a"): self.ROLLUP}
                )
            )

    def test_a_rollup_without_batching_is_built_and_left_for_the_validation_to_refuse(self):
        sent = env(
            PartitionedAssetTimetable,
            assets=self.A,
            default_mapper=encode_partition_mapper(self.ROLLUP),
            batch_asset_events=False,
        )

        with pytest.raises(AirflowTimetableInvalid, match="Partition rollups require batch_asset_events"):
            build(sent).validate()


class TestBuildCombinedTimetable:
    def test_the_timetable_of_a_plugin_is_the_one_its_stored_form_decodes_to(self):
        inner = ScheduledRuntimePartitionTimetable("0 5 * * *", timezone="UTC")
        with patch(
            "airflow.plugins_manager.get_timetables_plugins",
            autospec=True,
            return_value={PLUGIN: ScheduledRuntimePartitionTimetable},
        ):
            sent = env(AssetOrTimeSchedule, assets=asset("a"), timetable=encode_timetable(inner))

            assert isinstance(build(sent).timetable, ScheduledRuntimePartitionTimetable)
            assert stored(sent) == encode_timetable(AssetOrTimeSchedule(assets=Asset("a"), timetable=inner))

    @pytest.mark.parametrize(
        "inner",
        [
            pytest.param(env(AssetTriggeredTimetable, assets=asset("b")), id="asset triggered"),
            pytest.param(env(PartitionedAssetTimetable, assets=asset("b")), id="partitioned"),
            pytest.param(
                env(AssetOrTimeSchedule, assets=asset("b"), timetable=env(OnceTimetable)), id="asset or time"
            ),
            pytest.param(
                env(AssetAndTimeSchedule, assets=asset("b"), timetable=env(OnceTimetable)),
                id="asset and time",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset", "name": "b"}),
                id="asset as an SDK sends it",
            ),
        ],
    )
    @pytest.mark.parametrize("outer", [AssetOrTimeSchedule, AssetAndTimeSchedule])
    def test_a_timetable_that_takes_assets_is_refused_before_its_assets_are_read(self, outer, inner):
        sent = env(outer, assets=asset("a"), timetable=inner)

        with pytest.raises(
            ValueError,
            match="^Invalid timetable at /timetable/__kwargs/timetable: "
            "A timetable that takes assets cannot be combined with assets$",
        ):
            build(sent)

    @pytest.mark.parametrize(
        ("combined", "message"),
        [
            pytest.param(
                env(NullTimetable),
                ": A timetable that never schedules cannot be combined with assets",
                id="no schedule",
            ),
            pytest.param(None, ": Field required", id="null"),
            pytest.param("@daily", ": Input should be a valid dictionary", id="cron string"),
            pytest.param(
                {"__type": "x", "__var": {}}, ": TimetableNotRegistered: ", id="stored form of no plugin"
            ),
            pytest.param(
                env(CronTriggerTimetable, expression="@daily"),
                "/__kwargs/timezone: Field required",
                id="missing argument",
            ),
        ],
    )
    def test_a_timetable_that_cannot_be_combined_is_an_error_where_it_sits(self, combined, message):
        sent = env(AssetOrTimeSchedule, assets=asset("a"), timetable=combined)

        with pytest.raises(
            ValueError, match=f"^Invalid timetable at /timetable/__kwargs/timetable{re.escape(message)}"
        ):
            build(sent)


class TestBuildScheduleString:
    @pytest.mark.parametrize(
        "schedule",
        ["@daily", "@hourly", "@weekly", "@monthly", "@quarterly", "@yearly", "0 5 * * 1-5", "*/10 * * * *"],
    )
    @pytest.mark.parametrize("data_intervals", ["False", "True"])
    def test_a_cron_expression_is_the_timetable_a_python_dag_gets(self, schedule, data_intervals):
        with conf_vars({("scheduler", "create_cron_data_intervals"): data_intervals}):
            expected = (
                CronDataIntervalTimetable(schedule, UTC)
                if data_intervals == "True"
                else CronTriggerTimetable(schedule, timezone=UTC)
            )

            assert stored(schedule) == encode_timetable(expected)

    @pytest.mark.parametrize(
        ("schedule", "expected"),
        [
            pytest.param(None, NullTimetable(), id="none"),
            pytest.param("@once", OnceTimetable(), id="once"),
            pytest.param("@continuous", ContinuousTimetable(), id="continuous"),
        ],
    )
    def test_a_schedule_without_a_cadence_is_the_timetable_a_python_dag_gets(self, schedule, expected):
        assert stored(schedule) == encode_timetable(expected)

    def test_the_timezone_of_the_dag_is_the_one_of_the_cron_expression(self):
        with conf_vars({("scheduler", "create_cron_data_intervals"): "False"}):
            assert stored("0 5 * * *", timezone="Europe/Amsterdam") == encode_timetable(
                CronTriggerTimetable("0 5 * * *", timezone=pendulum.timezone("Europe/Amsterdam"))
            )

    @pytest.mark.parametrize("schedule", ["@once", "@continuous"])
    def test_the_data_interval_setting_does_not_change_a_schedule_without_a_cadence(self, schedule):
        with conf_vars({("scheduler", "create_cron_data_intervals"): "True"}):
            assert stored(schedule)["__type"].endswith(("OnceTimetable", "ContinuousTimetable"))

    @pytest.mark.parametrize("schedule", [5, True, [], ["@daily"]])
    def test_a_schedule_that_is_not_a_string_null_or_an_envelope_is_refused(self, schedule):
        with pytest.raises(ValueError, match="Invalid timetable at /timetable: Input should be a valid dict"):
            build(schedule)


CRON = {"expression": "@daily", "timezone": "UTC"}


ASSET_AND_ONCE = {"assets": asset("a"), "timetable": env(OnceTimetable)}


class TestTakesAssets:
    def test_only_the_asset_timetables_take_assets(self):
        classes = {
            **get_builtin_timetable_classes(),
            **get_builtin_partition_mapper_classes(),
            **get_builtin_window_classes(),
            **get_builtin_wait_policy_classes(),
        }

        assert {path for path, cls in classes.items() if _takes_assets(cls)} == {
            "airflow.timetables.assets.AssetAndTimeSchedule",
            "airflow.timetables.assets.AssetOrTimeSchedule",
            "airflow.timetables.simple.AssetTriggeredTimetable",
            "airflow.timetables.simple.PartitionedAssetTimetable",
        }

    def test_a_parameter_named_assets_does_not_make_a_class_take_assets(self):
        class Takes:
            def __init__(self, assets: list[str]):
                pass

        assert not _takes_assets(Takes)


class TestBuildErrors:
    @pytest.mark.parametrize(
        ("sent", "at", "message"),
        [
            pytest.param(
                env(CronTriggerTimetable, timezone="UTC"), "expression", "Field required", id="missing"
            ),
            pytest.param(
                env(CronTriggerTimetable, expression="@daily", timezone=None),
                "timezone",
                "Field required",
                id="required but null",
            ),
            pytest.param(
                env(CronTriggerTimetable, expression=5, timezone="UTC"),
                "expression",
                "Input should be a valid string",
                id="not a string",
            ),
            pytest.param(
                env(CronTriggerTimetable, expression="@daily", timezone="Not/AZone"),
                "timezone",
                "'Not/AZone' is not a timezone",
                id="not a timezone",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, other=1),
                "other",
                "Extra inputs are not permitted",
                id="unknown argument",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval="5"),
                "interval",
                "Input should be a valid number",
                id="duration as a string",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval=True),
                "interval",
                "Input should be a valid number",
                id="duration as a boolean",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval=float("nan")),
                "interval",
                "Input should be a finite number",
                id="duration not a number",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval=float("inf")),
                "interval",
                "Input should be a finite number",
                id="duration infinite",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, interval=1e20),
                "interval",
                "The duration is too long",
                id="duration too long",
            ),
            pytest.param(
                env(CronTriggerTimetable, **CRON, run_immediately="yes"),
                "run_immediately",
                "Input should be a valid number",
                id="run immediately",
            ),
            pytest.param(
                env(CronPartitionTimetable, cron="@daily", timezone="UTC", run_offset=1.5),
                "run_offset",
                "Input should be a valid integer",
                id="not an integer",
            ),
            pytest.param(
                env(CronPartitionTimetable, cron="@daily", timezone="UTC", run_offset=True),
                "run_offset",
                "Input should be a valid integer",
                id="integer as a boolean",
            ),
            pytest.param(
                env(MultipleCronTriggerTimetable, crons=[], timezone="UTC"),
                "crons",
                "List should have at least 1 item",
                id="no crons",
            ),
            pytest.param(
                env(MultipleCronTriggerTimetable, crons="@daily", timezone="UTC"),
                "crons",
                "Input should be a valid list",
                id="crons as a string",
            ),
            pytest.param(
                env(MultipleCronTriggerTimetable, crons=["@daily", 1], timezone="UTC"),
                "crons/1",
                "Input should be a valid string",
                id="a cron that is not a string",
            ),
            pytest.param(
                env(EventsTimetable, event_dates="2026-03-01T00:00:00Z"),
                "event_dates",
                "Input should be a valid list",
                id="events not a list",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=["2026-03-01T00:00:00Z", "2026-03-01T00:00:00"]),
                "event_dates/1",
                "Input should have timezone info",
                id="event without offset",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=["tomorrow"]),
                "event_dates/0",
                "Invalid isoformat string: 'tomorrow'",
                id="event not a date",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=["20250301"]),
                "event_dates/0",
                "Input should have timezone info",
                id="event of digits only",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=["1735689600"]),
                "event_dates/0",
                "Invalid isoformat string: '1735689600'",
                id="event as a timestamp",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=[1767225600]),
                "event_dates/0",
                "Input should be a valid string",
                id="event as a number",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=[], presorted=True),
                "presorted",
                "Extra inputs are not permitted",
                id="presorted",
            ),
            pytest.param(
                env(AssetTriggeredTimetable), "assets", "Field required", id="asset timetable without assets"
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets="a"),
                "assets",
                "Input should be an asset, an alias, a reference or a condition of them",
                id="assets not an object",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset_alias", "name": "al"}),
                "assets",
                "Input is not an asset condition: KeyError('group')",
                id="alias without a group",
            ),
            pytest.param(
                env(AssetTriggeredTimetable, assets={"__type": "asset_any", "objects": ["a"]}),
                "assets",
                "Input is not an asset condition: TypeError",
                id="condition of strings",
            ),
            pytest.param(
                env(AssetAndTimeSchedule, **ASSET_AND_ONCE, batch_asset_events=True),
                "batch_asset_events",
                "Extra inputs are not permitted",
                id="batch for asset and time",
            ),
            pytest.param(
                env(PartitionedAssetTimetable, assets=asset("a"), partition_mapper_config=[]),
                "partition_mapper_config",
                "Extra inputs are not permitted",
                id="mappers under their Python name",
            ),
            pytest.param(
                env(PartitionedAssetTimetable, assets=asset("a"), mappers={"a": 1}),
                "mappers",
                "Input should be a valid list",
                id="mappers not a list",
            ),
            pytest.param(
                env(PartitionedAssetTimetable, assets=asset("a"), mappers=[[asset("a")]]),
                "mappers/0/1",
                "Field required",
                id="mapper pair too short",
            ),
            pytest.param(
                env(PartitionedAssetTimetable, assets=asset("a"), mappers=[[{"__type": "asset_alias"}, {}]]),
                "mappers/0/0",
                "Input is not an asset condition: KeyError('name')",
                id="mapper asset",
            ),
            pytest.param(
                env(EventsTimetable, event_dates=[], restrict_to_events="yes"),
                "restrict_to_events",
                "Input should be a valid boolean",
                id="not a boolean",
            ),
        ],
    )
    def test_an_argument_the_constructor_does_not_take_is_an_error_where_it_sits(self, sent, at, message):
        with pytest.raises(
            ValueError, match=f"^Invalid timetable at /timetable/__kwargs/{at}: {re.escape(message)}"
        ):
            build(sent)

    def test_every_invalid_argument_is_reported(self):
        sent = env(CronTriggerTimetable, expression=5, interval="5", other=1)

        with pytest.raises(ValueError, match="^Invalid timetable") as ctx:
            build(sent)

        assert [line.partition(": ")[0] for line in str(ctx.value).splitlines()] == [
            "Invalid timetable at /timetable/__kwargs/expression",
            "Invalid timetable at /timetable/__kwargs/timezone",
            "Invalid timetable at /timetable/__kwargs/interval",
            "Invalid timetable at /timetable/__kwargs/other",
        ]

    @pytest.mark.parametrize(
        ("sent", "message"),
        [
            pytest.param(3, ": Input should be a valid dictionary", id="number"),
            pytest.param({}, "/__type: Field required", id="empty"),
            pytest.param({"__type": 3}, "/__type: Input should be a valid string", id="path number"),
            pytest.param({"__type": ""}, ": '' is not a built-in timetable", id="empty path"),
            pytest.param(
                {"__type": PATHS[OnceTimetable], "extra": 1},
                "/extra: Extra inputs are not permitted",
                id="extra key",
            ),
            pytest.param(
                {"__type": PATHS[OnceTimetable], "__kwargs": []},
                "/__kwargs: Input should be a valid dictionary",
                id="kwargs list",
            ),
            pytest.param(
                env("my_plugin.MyTimetable"),
                ": 'my_plugin.MyTimetable' is not a built-in timetable that a language SDK can send",
                id="plugin timetable",
            ),
        ],
    )
    def test_a_value_that_is_not_an_envelope_of_a_built_in_is_an_error(self, sent, message):
        with pytest.raises(ValueError, match=f"^Invalid timetable at /timetable{re.escape(message)}"):
            build(sent)

    def test_an_error_of_the_constructor_is_an_error_of_its_envelope(self):
        with patch.object(
            CronTriggerTimetable, "__attrs_post_init__", autospec=True, side_effect=ValueError("not built")
        ):
            with pytest.raises(ValueError, match="^Invalid timetable at /timetable: not built$"):
                build(env(CronTriggerTimetable, **CRON))


class TestIsStoredForm:
    @pytest.mark.parametrize(
        ("schedule", "is_stored"),
        [
            pytest.param({"__type": PATHS[OnceTimetable], "__var": {}}, True, id="envelope"),
            pytest.param(env(OnceTimetable), False, id="sdk form"),
            pytest.param("@daily", False, id="string"),
            pytest.param(None, False, id="null"),
        ],
    )
    def test_only_the_stored_envelope_is_the_stored_form(self, schedule, is_stored):
        assert is_stored_form(schedule) is is_stored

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
"""How the partition mappers, windows and wait policies that a language SDK writes are built."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import patch

import pytest

from airflow.example_dags.plugins.custom_partition_mapper import PrefixStripMapper
from airflow.sdk import (
    AllowedKeyMapper,
    ChainMapper,
    DayWindow,
    FanOutMapper,
    FixedKeyMapper,
    HourWindow,
    IdentityMapper,
    MinimumCount,
    MonthWindow,
    ProductMapper,
    QuarterWindow,
    RollupMapper,
    SegmentWindow,
    StartOfDayMapper,
    StartOfHourMapper,
    StartOfMonthMapper,
    StartOfQuarterMapper,
    StartOfWeekMapper,
    StartOfYearMapper,
    WaitForAll,
    WeekWindow,
    Window,
    YearWindow,
)
from airflow.serialization.encoders import (
    _Serializer,
    encode_partition_mapper,
    encode_wait_policy,
    encode_window,
)
from airflow.serialization.lang_sdk.encoders import build_timetable

if TYPE_CHECKING:
    from airflow.timetables.simple import PartitionedAssetTimetable

PATHS: dict[type, str] = {
    **_Serializer.BUILTIN_PARTITION_MAPPERS,
    **_Serializer.BUILTIN_WINDOWS,
    **_Serializer.BUILTIN_WAIT_POLICIES,
}
TEMPORAL = (
    StartOfHourMapper,
    StartOfDayMapper,
    StartOfWeekMapper,
    StartOfMonthMapper,
    StartOfQuarterMapper,
    StartOfYearMapper,
)
AT = "/timetable/__kwargs/default_mapper"
PREFIX_STRIP = "airflow.example_dags.plugins.custom_partition_mapper.PrefixStripMapper"


def env(cls: type | str, **kwargs: Any) -> dict[str, Any]:
    """Return what an SDK writes for the constructor *cls* called with *kwargs*."""
    return {"__type": PATHS[cls] if isinstance(cls, type) else cls, "__kwargs": kwargs}


def build(envelope: Any) -> Any:
    """Return the mapper that *envelope* describes, as the default one of a partitioned asset timetable."""
    asset = {"__type": "asset", "name": "a", "uri": "a", "group": "asset", "extra": {}}
    kwargs = {"assets": asset, "default_mapper": envelope}
    timetable = build_timetable(
        {"timetable": {"__type": "airflow.timetables.simple.PartitionedAssetTimetable", "__kwargs": kwargs}}
    )
    return cast("PartitionedAssetTimetable", timetable).default_partition_mapper


MAPPER_CASES = [
    pytest.param(env(IdentityMapper), IdentityMapper(), id="identity"),
    pytest.param(
        env(IdentityMapper, max_downstream_keys=5), IdentityMapper(max_downstream_keys=5), id="identity limit"
    ),
    pytest.param(env(FixedKeyMapper, downstream_key="all"), FixedKeyMapper("all"), id="fixed key"),
    pytest.param(
        env(AllowedKeyMapper, allowed_keys=["eu", "us"], max_downstream_keys=2),
        AllowedKeyMapper(["eu", "us"], max_downstream_keys=2),
        id="allowed key",
    ),
    *(pytest.param(env(cls), cls(), id=f"{cls.__name__} defaults") for cls in TEMPORAL),
    *(
        pytest.param(
            env(
                cls,
                timezone="Europe/Amsterdam",
                input_format="%Y-%m-%d",
                output_format="%Y",
                max_downstream_keys=9,
            ),
            cls(
                timezone="Europe/Amsterdam",
                input_format="%Y-%m-%d",
                output_format="%Y",
                max_downstream_keys=9,
            ),
            id=f"{cls.__name__} options",
        )
        for cls in TEMPORAL
    ),
    pytest.param(
        env(ChainMapper, mappers=[env(StartOfWeekMapper), env(StartOfMonthMapper)], max_downstream_keys=1),
        ChainMapper(StartOfWeekMapper(), StartOfMonthMapper(), max_downstream_keys=1),
        id="chain of two",
    ),
    pytest.param(
        env(
            ChainMapper,
            mappers=[env(StartOfHourMapper), env(StartOfDayMapper), env(FixedKeyMapper, downstream_key="x")],
        ),
        ChainMapper(StartOfHourMapper(), StartOfDayMapper(), FixedKeyMapper("x")),
        id="chain of three",
    ),
    pytest.param(
        env(ProductMapper, mappers=[env(IdentityMapper), env(AllowedKeyMapper, allowed_keys=["eu"])]),
        ProductMapper(IdentityMapper(), AllowedKeyMapper(["eu"])),
        id="product",
    ),
    pytest.param(
        env(
            ProductMapper,
            mappers=[env(IdentityMapper), env(StartOfDayMapper)],
            delimiter=":",
            max_downstream_keys=4,
        ),
        ProductMapper(IdentityMapper(), StartOfDayMapper(), delimiter=":", max_downstream_keys=4),
        id="product with a delimiter",
    ),
    pytest.param(
        env(RollupMapper, upstream_mapper=env(StartOfHourMapper), window=env(HourWindow)),
        RollupMapper(upstream_mapper=StartOfHourMapper(), window=HourWindow()),
        id="rollup",
    ),
    pytest.param(
        env(
            RollupMapper,
            upstream_mapper=env(StartOfDayMapper),
            window=env(DayWindow, direction="forward"),
            wait_policy=env(WaitForAll),
        ),
        RollupMapper(
            upstream_mapper=StartOfDayMapper(),
            window=DayWindow(direction=Window.Direction.FORWARD),
            wait_policy=WaitForAll(),
        ),
        id="rollup waits for all",
    ),
    pytest.param(
        env(
            RollupMapper,
            upstream_mapper=env(StartOfMonthMapper, input_format="%Y-%m-%d"),
            window=env(MonthWindow),
            wait_policy=env(MinimumCount, n=-2),
            max_downstream_keys=3,
        ),
        RollupMapper(
            upstream_mapper=StartOfMonthMapper(input_format="%Y-%m-%d"),
            window=MonthWindow(),
            wait_policy=MinimumCount(-2),
            max_downstream_keys=3,
        ),
        id="rollup with a minimum count",
    ),
    pytest.param(
        env(
            RollupMapper,
            upstream_mapper=env(FixedKeyMapper, downstream_key="all_regions"),
            window=env(SegmentWindow, segments=["eu", "us"]),
            wait_policy=env(MinimumCount, n=1),
        ),
        RollupMapper(
            upstream_mapper=FixedKeyMapper("all_regions"),
            window=SegmentWindow(["eu", "us"]),
            wait_policy=MinimumCount(1),
        ),
        id="rollup over segments",
    ),
    pytest.param(
        env(
            RollupMapper,
            upstream_mapper=env(StartOfQuarterMapper),
            window=env(QuarterWindow, direction="backward"),
        ),
        RollupMapper(
            upstream_mapper=StartOfQuarterMapper(), window=QuarterWindow(direction=Window.Direction.BACKWARD)
        ),
        id="rollup with a backward window",
    ),
    pytest.param(
        env(RollupMapper, upstream_mapper=env(StartOfYearMapper), window=env(YearWindow)),
        RollupMapper(upstream_mapper=StartOfYearMapper(), window=YearWindow()),
        id="rollup over a year",
    ),
    pytest.param(
        env(FanOutMapper, upstream_mapper=env(StartOfWeekMapper), window=env(WeekWindow)),
        FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=WeekWindow()),
        id="fan out with the default downstream mapper",
    ),
    pytest.param(
        env(
            FanOutMapper,
            upstream_mapper=env(StartOfWeekMapper),
            window=env(WeekWindow, direction="backward"),
            max_downstream_keys=7,
        ),
        FanOutMapper(
            upstream_mapper=StartOfWeekMapper(),
            window=WeekWindow(direction=Window.Direction.BACKWARD),
            max_downstream_keys=7,
        ),
        id="fan out backward",
    ),
    pytest.param(
        env(
            FanOutMapper,
            upstream_mapper=env(StartOfDayMapper),
            window=env(HourWindow),
            downstream_mapper=env(StartOfHourMapper),
        ),
        FanOutMapper(
            upstream_mapper=StartOfDayMapper(), window=HourWindow(), downstream_mapper=StartOfHourMapper()
        ),
        id="fan out with a downstream mapper",
    ),
    pytest.param(
        env(
            FanOutMapper,
            upstream_mapper=env(IdentityMapper),
            window=env(SegmentWindow, segments=["eu", "us"]),
            downstream_mapper=env(IdentityMapper),
        ),
        FanOutMapper(
            upstream_mapper=IdentityMapper(),
            window=SegmentWindow(["eu", "us"]),
            downstream_mapper=IdentityMapper(),
        ),
        id="fan out over segments",
    ),
]


def _paths(value: Any) -> set[str]:
    """Return every import path in an envelope, at any depth."""
    if isinstance(value, dict):
        found = {value["__type"]} if "__type" in value else set()
        return found.union(*(_paths(item) for item in value.values()))
    if isinstance(value, list):
        return set().union(*(_paths(item) for item in value))
    return set()


@pytest.fixture
def plugin_mapper():
    with patch(
        "airflow.plugins_manager.get_partition_mapper_plugins",
        autospec=True,
        return_value={PREFIX_STRIP: PrefixStripMapper},
    ):
        yield


class TestBuildMapper:
    @pytest.mark.parametrize(("envelope", "direct"), MAPPER_CASES)
    def test_a_mapper_is_the_one_a_python_dag_constructs(self, envelope, direct):
        built = build(envelope)

        assert type(built) is type(direct)
        assert encode_partition_mapper(built) == encode_partition_mapper(direct)

    def test_every_built_in_mapper_window_and_wait_policy_is_built(self):
        covered = set().union(*(_paths(case.values[0]) for case in MAPPER_CASES))

        assert covered == set(PATHS.values())

    @pytest.mark.parametrize(
        ("window", "direct"),
        [
            pytest.param(env(cls), cls(), id=cls.__name__)
            for cls in (HourWindow, DayWindow, WeekWindow, MonthWindow, QuarterWindow, YearWindow)
        ],
    )
    def test_a_window_is_the_one_a_python_dag_constructs(self, window, direct):
        mapper = build(
            env(
                FanOutMapper,
                upstream_mapper=env(StartOfHourMapper),
                window=window,
                downstream_mapper=env(IdentityMapper),
            )
        )

        assert encode_window(mapper.window) == encode_window(direct)

    def test_a_wait_policy_is_the_one_a_python_dag_constructs(self):
        mapper = build(
            env(
                RollupMapper,
                upstream_mapper=env(StartOfDayMapper),
                window=env(DayWindow),
                wait_policy=env(MinimumCount, n=5),
            )
        )

        assert encode_wait_policy(mapper.wait_policy) == encode_wait_policy(MinimumCount(5))

    def test_an_argument_that_is_null_is_one_that_is_left_out(self):
        built = build(
            env(
                RollupMapper,
                upstream_mapper=env(StartOfDayMapper, timezone=None, output_format=None),
                window=env(DayWindow, direction=None),
                wait_policy=None,
                max_downstream_keys=None,
            )
        )

        assert encode_partition_mapper(built) == encode_partition_mapper(
            RollupMapper(upstream_mapper=StartOfDayMapper(), window=DayWindow())
        )

    def test_an_envelope_without_arguments_takes_the_defaults(self):
        assert encode_partition_mapper(build({"__type": PATHS[IdentityMapper]})) == encode_partition_mapper(
            IdentityMapper()
        )

    def test_a_mapper_of_a_plugin_is_the_one_its_stored_form_decodes_to(self, plugin_mapper):
        stored = encode_partition_mapper(PrefixStripMapper("eu"))

        built = build(env(ChainMapper, mappers=[stored, env(FixedKeyMapper, downstream_key="all")]))

        assert encode_partition_mapper(built) == encode_partition_mapper(
            ChainMapper(PrefixStripMapper("eu"), FixedKeyMapper("all"))
        )

    def test_a_mapper_of_a_plugin_is_the_upstream_mapper_of_a_rollup(self, plugin_mapper):
        stored = encode_partition_mapper(PrefixStripMapper("eu"))

        built = build(env(RollupMapper, upstream_mapper=stored, window=env(SegmentWindow, segments=["a"])))

        assert encode_partition_mapper(built) == encode_partition_mapper(
            RollupMapper(upstream_mapper=PrefixStripMapper("eu"), window=SegmentWindow(["a"]))
        )

    def test_a_stored_form_that_cannot_be_decoded_is_an_error_where_it_sits(self, plugin_mapper):
        stored = {"__type": PREFIX_STRIP, "__var": {}}

        with pytest.raises(
            ValueError, match=f"^Invalid timetable at {AT}/__kwargs/mappers/0: KeyError: 'prefix'"
        ):
            build(env(ChainMapper, mappers=[stored, env(IdentityMapper)]))


class TestBuildMapperErrors:
    @pytest.mark.parametrize(
        ("envelope", "message"),
        [
            pytest.param("identity", ": Input should be a valid dictionary", id="not an object"),
            pytest.param({"__kwargs": {}}, "/__type: Field required", id="no type"),
            pytest.param({"__type": 3}, "/__type: Input should be a valid string", id="type not a string"),
            pytest.param(
                {"__type": PATHS[IdentityMapper], "__kwargs": []},
                "/__kwargs: Input should be a valid dictionary",
                id="kwargs",
            ),
            pytest.param(
                env("my_plugin.MyMapper"),
                ": 'my_plugin.MyMapper' is not a built-in partition mapper that a language SDK can send",
                id="plugin mapper that the sidecar did not build",
            ),
            pytest.param(
                env(IdentityMapper, other=1),
                "/__kwargs/other: Extra inputs are not permitted",
                id="unknown argument",
            ),
            pytest.param(
                env(IdentityMapper, max_downstream_keys=0),
                ": max_downstream_keys must be a positive integer",
                id="limit zero",
            ),
            pytest.param(
                env(IdentityMapper, max_downstream_keys=True),
                "/__kwargs/max_downstream_keys: Input should be a valid integer",
                id="limit boolean",
            ),
            pytest.param(
                env(FixedKeyMapper), "/__kwargs/downstream_key: Field required", id="fixed key without key"
            ),
            pytest.param(
                env(FixedKeyMapper, downstream_key=""),
                ": FixedKeyMapper downstream_key must be a non-empty str",
                id="fixed key empty",
            ),
            pytest.param(
                env(AllowedKeyMapper, allowed_keys="eu"),
                "/__kwargs/allowed_keys: Input should be a valid list",
                id="allowed keys string",
            ),
            pytest.param(
                env(StartOfDayMapper, timezone="Not/AZone"),
                "/__kwargs/timezone: 'Not/AZone' is not a timezone",
                id="timezone",
            ),
            pytest.param(
                env(ChainMapper, mappers=[env(IdentityMapper)]),
                "/__kwargs/mappers: List should have at least 2 items",
                id="chain of one",
            ),
            pytest.param(
                env(ProductMapper, mappers=env(IdentityMapper)),
                "/__kwargs/mappers: Input should be a valid list",
                id="product of one mapper",
            ),
            pytest.param(env(ChainMapper), "/__kwargs/mappers: Field required", id="chain without mappers"),
            pytest.param(
                env(RollupMapper, upstream_mapper=env(StartOfDayMapper)),
                "/__kwargs/window: Field required",
                id="rollup window",
            ),
            pytest.param(
                env(RollupMapper, upstream_mapper=env(IdentityMapper), window=env(DayWindow)),
                ": DayWindow expects decoded values of type 'datetime', but IdentityMapper decodes to 'str'",
                id="rollup granularity",
            ),
            pytest.param(
                env(FanOutMapper, upstream_mapper=env(StartOfHourMapper), window=env(HourWindow)),
                ": FanOutMapper has no default downstream_mapper for window type HourWindow",
                id="fan out needs a downstream mapper",
            ),
            pytest.param(
                env(
                    ChainMapper,
                    mappers=[
                        env(IdentityMapper),
                        env(
                            RollupMapper,
                            upstream_mapper=env(StartOfDayMapper, timezone="Not/AZone"),
                            window=env(DayWindow),
                        ),
                    ],
                ),
                "/__kwargs/mappers/1/__kwargs/upstream_mapper/__kwargs/timezone: 'Not/AZone' is not a timezone",
                id="nested mapper",
            ),
        ],
    )
    def test_a_mapper_that_cannot_be_built_says_why_and_where(self, envelope, message):
        with pytest.raises(ValueError, match=f"^Invalid timetable at {AT}{re.escape(message)}"):
            build(envelope)

    @pytest.mark.parametrize(
        ("window", "message"),
        [
            pytest.param(
                env(DayWindow, direction="sideways"),
                "/__kwargs/direction: Input should be 'backward' or 'forward'",
                id="direction",
            ),
            pytest.param(
                env(DayWindow, segments=["a"]),
                "/__kwargs/segments: Extra inputs are not permitted",
                id="segments on a day",
            ),
            pytest.param(env(SegmentWindow), "/__kwargs/segments: Field required", id="segments missing"),
            pytest.param(
                env(SegmentWindow, segments="eu"),
                "/__kwargs/segments: Input should be a valid list",
                id="segments string",
            ),
            pytest.param(
                env(SegmentWindow, segments=[]),
                ": SegmentWindow requires at least one segment key",
                id="no segments",
            ),
            pytest.param(
                env("my_plugin.windows.Fiscal"),
                ": 'my_plugin.windows.Fiscal' is not a built-in window",
                id="plugin window",
            ),
            pytest.param(
                env("airflow.partition_mappers.window.Window"),
                ": 'airflow.partition_mappers.window.Window' is not a built-in window",
                id="window base class",
            ),
            pytest.param(
                env(IdentityMapper),
                ": 'airflow.partition_mappers.identity.IdentityMapper' is not a built-in window",
                id="a mapper as a window",
            ),
        ],
    )
    def test_a_window_that_cannot_be_built_says_why_and_where(self, window, message):
        envelope = env(RollupMapper, upstream_mapper=env(StartOfDayMapper), window=window)

        with pytest.raises(
            ValueError, match=f"^Invalid timetable at {AT}/__kwargs/window{re.escape(message)}"
        ):
            build(envelope)

    @pytest.mark.parametrize(
        ("policy", "message"),
        [
            pytest.param(env(MinimumCount), "/__kwargs/n: Field required", id="count missing"),
            pytest.param(env(MinimumCount, n=0), ": MinimumCount(0) is degenerate", id="count zero"),
            pytest.param(
                env(MinimumCount, n=2.5), "/__kwargs/n: Input should be a valid integer", id="count fraction"
            ),
            pytest.param(
                env(WaitForAll, n=1),
                "/__kwargs/n: Extra inputs are not permitted",
                id="count on wait for all",
            ),
            pytest.param(
                env("my_plugin.policies.Quorum"),
                ": 'my_plugin.policies.Quorum' is not a built-in wait policy",
                id="plugin policy",
            ),
        ],
    )
    def test_a_wait_policy_that_cannot_be_built_says_why_and_where(self, policy, message):
        envelope = env(
            RollupMapper, upstream_mapper=env(StartOfDayMapper), window=env(DayWindow), wait_policy=policy
        )

        with pytest.raises(
            ValueError, match=f"^Invalid timetable at {AT}/__kwargs/wait_policy{re.escape(message)}"
        ):
            build(envelope)

    def test_every_invalid_argument_at_any_depth_is_reported(self):
        envelope = env(
            RollupMapper,
            upstream_mapper=env(StartOfDayMapper, timezone="Not/AZone", input_format=3),
            window=env(DayWindow, direction="sideways"),
            wait_policy=env(MinimumCount),
        )

        with pytest.raises(ValueError, match="^Invalid timetable") as ctx:
            build(envelope)

        assert [line.partition(": ")[0] for line in str(ctx.value).splitlines()] == [
            f"Invalid timetable at {AT}/__kwargs/upstream_mapper/__kwargs/timezone",
            f"Invalid timetable at {AT}/__kwargs/upstream_mapper/__kwargs/input_format",
            f"Invalid timetable at {AT}/__kwargs/window/__kwargs/direction",
            f"Invalid timetable at {AT}/__kwargs/wait_policy/__kwargs/n",
        ]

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

import re
from datetime import timedelta

import pendulum
import pytest
import time_machine

from airflow._shared.timezones.timezone import utc
from airflow.models.dagrun import RUN_ID_REGEX
from airflow.sdk import (
    CronDataIntervalTimetable as SdkCronDataIntervalTimetable,
    CronPartitionTimetable as SdkCronPartitionTimetable,
    CronTriggerTimetable as SdkCronTriggerTimetable,
    MultipleCronTriggerTimetable as SdkMultipleCronTriggerTimetable,
)
from airflow.serialization.decoders import decode_timetable
from airflow.serialization.encoders import encode_timetable
from airflow.timetables.base import TimeRestriction
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.timetables.trigger import (
    CronPartitionTimetable,
    CronTriggerTimetable,
    MultipleCronTriggerTimetable,
)
from airflow.utils.types import DagRunType

DAILY = "0 0 * * *"
HOURLY = "0 * * * *"
SEED = "my_dag"
MAX_JITTER = timedelta(hours=1)
JITTER = {"seed": SEED, "max_jitter": MAX_JITTER}  # an offset of 0:35:22
# A window far longer than the gap between hourly ticks; this seed gives an offset of 2:52:07.
OVERSIZED_JITTER = {"seed": "dag_0", "max_jitter": timedelta(hours=3)}
DAY = pendulum.datetime(2026, 10, 1, tz="UTC")


def _multiple(cron, **kwargs):
    # A second cron 15 minutes after the first, so two ticks fall within one jitter offset.
    return MultipleCronTriggerTimetable(cron, cron.replace("0 ", "15 ", 1), **kwargs)


def _partition_with_run_offset(run_offset):
    def make(cron, **kwargs):
        return CronPartitionTimetable(cron, run_offset=run_offset, **kwargs)

    return make


KINDS = [
    pytest.param(CronTriggerTimetable, id="trigger"),
    pytest.param(CronDataIntervalTimetable, id="data-interval"),
    pytest.param(CronPartitionTimetable, id="partition"),
    pytest.param(_partition_with_run_offset(1), id="partition-run-offset-1"),
    pytest.param(_partition_with_run_offset(-1), id="partition-run-offset-minus-1"),
    pytest.param(_multiple, id="multiple"),
]
CORE_AND_SDK_CLASSES = [
    CronTriggerTimetable,
    CronDataIntervalTimetable,
    CronPartitionTimetable,
    MultipleCronTriggerTimetable,
    SdkCronTriggerTimetable,
    SdkCronDataIntervalTimetable,
    SdkCronPartitionTimetable,
    SdkMultipleCronTriggerTimetable,
]


def _offset(timetable):
    if isinstance(timetable, MultipleCronTriggerTimetable):
        timetable = timetable._timetables[0]
    return timetable._offset


def _tick(info):
    """Identify the cron tick a run belongs to, whatever its ``run_after``."""
    return info.partition_date or info.data_interval.end


def _walk(timetables, restriction):
    """Get the runs the scheduler would create, asking each timetable in turn for the run after the last."""
    infos, info = [], None
    for timetable in timetables:
        info = timetable.next_dagrun_info_v2(last_dagrun_info=info, restriction=restriction)
        if info is None:
            break
        infos.append(info)
    return infos


def _expected(plain, offsets, restriction):
    """
    Get the runs of the plain timetable, each delayed by its offset.

    A delay is always shorter than the gap to the next tick: a longer offset wraps around within it.
    """
    infos = _walk([plain] * len(offsets), restriction)
    ticks = _walk([plain] * (len(infos) + 1), restriction._replace(latest=None))
    return [
        info._replace(run_after=info.run_after + offset % (following.run_after - info.run_after))
        for info, offset, following in zip(infos, offsets, ticks[1:])
    ]


@pytest.mark.parametrize("make", KINDS)
@pytest.mark.parametrize(
    ("cron", "jitter"),
    [pytest.param(DAILY, JITTER, id="daily"), pytest.param(HOURLY, OVERSIZED_JITTER, id="oversized-jitter")],
)
@pytest.mark.parametrize("timezone", ["UTC", "America/New_York"])  # 2026-03-08 is a DST change there
def test_jitter_only_delays_run_after(make, cron, jitter, timezone):
    """Logical date, data interval and partition are the same as without jitter; only ``run_after`` moves."""
    restriction = TimeRestriction(pendulum.datetime(2026, 3, 6, tz=timezone), None, catchup=True)
    plain, jittered = make(cron, timezone=timezone), make(cron, timezone=timezone, **jitter)
    assert _offset(jittered) > timedelta(minutes=15)
    expected = _expected(plain, [_offset(jittered)] * 8, restriction)
    assert len(expected) == 8
    assert _walk([jittered] * 8, restriction) == expected


@pytest.mark.parametrize("make", KINDS)
@pytest.mark.parametrize(
    "now",
    [
        pytest.param(DAY + timedelta(minutes=5), id="before-the-delayed-run"),
        pytest.param(DAY + timedelta(minutes=20), id="between-close-ticks"),
        pytest.param(DAY + timedelta(hours=3), id="after-the-delayed-run"),
    ],
)
@pytest.mark.parametrize("earliest", [DAY - timedelta(days=30), None], ids=["start-date", "no-start-date"])
def test_jitter_only_delays_run_after_without_catchup(make, now, earliest):
    restriction = TimeRestriction(earliest, None, catchup=False)
    plain, jittered = make(DAILY, timezone=utc), make(DAILY, timezone=utc, **JITTER)
    with time_machine.travel(now, tick=False):
        expected = _expected(plain, [_offset(jittered)] * 3, restriction)
        assert len(expected) == 3
        assert _walk([jittered] * 3, restriction) == expected


@pytest.mark.parametrize("make", KINDS)
@pytest.mark.parametrize(
    ("earliest", "latest"),
    [
        pytest.param(DAY, DAY + timedelta(days=4), id="bounds-on-ticks"),
        pytest.param(
            DAY + timedelta(minutes=20),
            DAY + timedelta(days=4, minutes=20),
            id="bounds-within-the-offset-after-a-tick",
        ),
    ],
)
def test_start_and_end_dates_select_the_same_runs_with_jitter(make, earliest, latest):
    """A start date, end date or backfill range covers the same cron ticks whether or not jitter is on."""
    restriction = TimeRestriction(earliest, latest, catchup=True)
    plain, jittered = make(DAILY, timezone=utc), make(DAILY, timezone=utc, **JITTER)
    assert _offset(jittered) > timedelta(minutes=20)
    expected = _expected(plain, [_offset(jittered)] * 20, restriction)
    assert 4 <= len(expected) < 20
    assert _walk([jittered] * 20, restriction) == expected


@pytest.mark.parametrize("make", KINDS)
@pytest.mark.parametrize(
    ("cron", "first", "second", "order"),
    [
        pytest.param(DAILY, {}, JITTER, "aabbaa", id="off-on-off"),
        pytest.param(DAILY, JITTER, {"seed": "other", "max_jitter": MAX_JITTER}, "aabbaa", id="changed-seed"),
        pytest.param(
            DAILY, JITTER, {"seed": SEED, "max_jitter": timedelta(hours=2)}, "aabbaa", id="changed-max-jitter"
        ),
        pytest.param(HOURLY, {}, OVERSIZED_JITTER, "aabbaa", id="off-on-off-oversized-jitter"),
    ],
)
def test_changing_jitter_settings_neither_skips_nor_repeats_a_run(make, cron, first, second, order):
    """Each run is planned from the previous one, which was created under the earlier settings."""
    restriction = TimeRestriction(DAY, None, catchup=True)
    timetables = {"a": make(cron, timezone=utc, **first), "b": make(cron, timezone=utc, **second)}
    assert _offset(timetables["a"]) != _offset(timetables["b"])
    phases = [timetables[name] for name in order]
    expected = _expected(make(cron, timezone=utc), [_offset(timetable) for timetable in phases], restriction)
    assert _walk(phases, restriction) == expected


@pytest.mark.parametrize("make", KINDS)
@pytest.mark.parametrize(
    ("cron", "jitter"),
    [pytest.param(DAILY, JITTER, id="daily"), pytest.param(HOURLY, OVERSIZED_JITTER, id="oversized-jitter")],
)
def test_a_jittered_run_is_created_before_the_next_tick(make, cron, jitter):
    restriction = TimeRestriction(DAY, None, catchup=True)
    plain, jittered = make(cron, timezone=utc), make(cron, timezone=utc, **jitter)
    ticks = [info.run_after for info in _walk([plain] * 9, restriction)]
    created = [info.run_after for info in _walk([jittered] * 8, restriction)]
    assert all(tick <= run_after < following for tick, run_after, following in zip(ticks, created, ticks[1:]))
    assert any(run_after > tick for tick, run_after in zip(ticks, created))


@pytest.mark.parametrize("make", KINDS)
@pytest.mark.parametrize("second", [{}, JITTER], ids=["turned-off", "kept-on"])
def test_no_tick_is_skipped_without_catchup_when_a_delayed_run_is_due(make, second):
    """Without catchup the newest tick wins, so a run delayed past the next tick would lose its turn."""
    restriction = TimeRestriction(DAY - timedelta(days=1), None, catchup=False)
    plain = make(HOURLY, timezone=utc)
    first, later = make(HOURLY, timezone=utc, **OVERSIZED_JITTER), make(HOURLY, timezone=utc, **second)
    infos, info = [], None
    with time_machine.travel(DAY, tick=False) as clock:
        for timetable in [first, first, later, later, later]:
            info = timetable.next_dagrun_info_v2(last_dagrun_info=info, restriction=restriction)
            infos.append(info)
            # The scheduler plans the next run when it creates this one.
            clock.move_to(info.run_after)
        clock.move_to(DAY)
        expected = _walk([plain] * 5, restriction)
    assert [_tick(info) for info in infos] == [_tick(info) for info in expected]


@pytest.mark.parametrize("make", KINDS)
@pytest.mark.parametrize("run_after", [DAY, DAY + timedelta(minutes=5), DAY + timedelta(hours=7)])
def test_manual_run_data_interval_ignores_jitter(make, run_after):
    plain, jittered = make(DAILY, timezone=utc), make(DAILY, timezone=utc, **JITTER)
    assert jittered.infer_manual_data_interval(run_after=run_after) == plain.infer_manual_data_interval(
        run_after=run_after
    )


def test_partition_backfill_ignores_jitter():
    window = {"earliest": DAY, "latest": DAY + timedelta(days=2)}
    plain = CronPartitionTimetable(DAILY, timezone=utc)
    jittered = CronPartitionTimetable(DAILY, timezone=utc, **JITTER)
    expected = list(plain.iter_partition_dagrun_infos(**window))
    assert len(expected) == 3
    assert list(jittered.iter_partition_dagrun_infos(**window)) == expected


def test_offset_is_stable_per_seed_and_spread_within_the_window():
    def offset(seed):
        return CronTriggerTimetable(DAILY, timezone=utc, seed=seed, max_jitter=MAX_JITTER)._offset

    assert offset("dag_a") == offset("dag_a")
    offsets = [offset(f"dag_{i}") for i in range(50)]
    assert all(timedelta(0) <= o < MAX_JITTER for o in offsets)
    assert len(set(offsets)) > 40


def test_offset_is_whole_seconds_so_run_ids_match_the_default_pattern():
    """A fractional offset would put fractions of a second into the run id, which ``RUN_ID_REGEX`` rejects."""
    for i in range(50):
        timetable = CronTriggerTimetable(
            DAILY, timezone=utc, seed=f"dag_{i}", max_jitter=timedelta(minutes=7)
        )
        assert timetable._offset.microseconds == 0
    timetable = CronTriggerTimetable(DAILY, timezone=utc, **JITTER)
    info = timetable.next_dagrun_info_v2(
        last_dagrun_info=None, restriction=TimeRestriction(DAY, None, catchup=True)
    )
    run_id = timetable.generate_run_id(
        run_type=DagRunType.SCHEDULED, run_after=info.run_after, data_interval=info.data_interval
    )
    assert re.match(RUN_ID_REGEX, run_id), run_id


def test_max_jitter_under_one_second_means_no_jitter():
    timetable = CronTriggerTimetable(DAILY, timezone=utc, seed=SEED, max_jitter=timedelta(milliseconds=500))
    assert timetable._offset == timedelta(0)


def test_multiple_cron_uses_one_offset_for_every_cron():
    timetable = MultipleCronTriggerTimetable("10 1 * * *", "40 2 * * *", timezone=utc, **JITTER)
    single = CronTriggerTimetable(DAILY, timezone=utc, **JITTER)
    assert {t._offset for t in timetable._timetables} == {single._offset}


@pytest.mark.parametrize("timetable_cls", CORE_AND_SDK_CLASSES)
def test_invalid_jitter_settings_are_rejected(timetable_cls):
    with pytest.raises(ValueError, match="seed"):
        timetable_cls(DAILY, timezone="UTC", seed="", max_jitter=MAX_JITTER)
    with pytest.raises(ValueError, match="negative"):
        timetable_cls(DAILY, timezone="UTC", seed=SEED, max_jitter=timedelta(hours=-1))
    with pytest.raises(TypeError, match="seed must be a string"):
        timetable_cls(DAILY, timezone="UTC", seed=42, max_jitter=MAX_JITTER)
    timetable_cls(DAILY, timezone="UTC", seed="", max_jitter=timedelta(0))


@pytest.mark.parametrize("make", KINDS)
def test_serialize_round_trip_keeps_jitter(make):
    timetable = make(DAILY, timezone=utc, **JITTER)
    data = timetable.serialize()
    assert (data["seed"], data["max_jitter"]) == (SEED, 3600.0)
    restored = type(timetable).deserialize(data)
    assert restored.serialize() == data
    assert _offset(restored) == _offset(timetable)


@pytest.mark.parametrize("make", KINDS)
def test_serialized_form_is_unchanged_without_jitter(make):
    """Existing Dags are not re-serialized on upgrade, and a seed alone does not count as jitter."""
    plain = make(DAILY, timezone=utc).serialize()
    assert "seed" not in plain
    assert "max_jitter" not in plain
    assert make(DAILY, timezone=utc, seed=SEED).serialize() == plain


@pytest.mark.parametrize(
    ("sdk_timetable", "core_timetable"),
    [
        pytest.param(
            sdk_cls(*crons, timezone="UTC", **JITTER), core_cls(*crons, timezone=utc, **JITTER), id=name
        )
        for name, sdk_cls, core_cls, crons in [
            ("trigger", SdkCronTriggerTimetable, CronTriggerTimetable, [DAILY]),
            ("data-interval", SdkCronDataIntervalTimetable, CronDataIntervalTimetable, [DAILY]),
            ("partition", SdkCronPartitionTimetable, CronPartitionTimetable, [DAILY]),
            ("multiple", SdkMultipleCronTriggerTimetable, MultipleCronTriggerTimetable, [DAILY, HOURLY]),
        ]
    ],
)
def test_sdk_timetable_decodes_to_core_timetable_with_the_same_offset(sdk_timetable, core_timetable):
    restored = decode_timetable(encode_timetable(sdk_timetable))
    assert type(restored) is type(core_timetable)
    assert _offset(restored) == _offset(core_timetable) > timedelta(0)


def test_jitter_is_part_of_equality():
    plain = CronTriggerTimetable(DAILY, timezone=utc)
    jittered = CronTriggerTimetable(DAILY, timezone=utc, **JITTER)
    same = CronTriggerTimetable(DAILY, timezone=utc, **JITTER)
    assert plain != jittered
    assert jittered == same
    assert hash(jittered) == hash(same)
    # The seed is not serialized when jitter is off, so on its own it must not make timetables differ.
    seed_only = CronTriggerTimetable(DAILY, timezone=utc, seed=SEED)
    assert seed_only == plain
    assert hash(seed_only) == hash(plain)


def test_description_mentions_the_offset_once():
    plain = CronTriggerTimetable(DAILY, timezone=utc)
    jittered = CronTriggerTimetable(DAILY, timezone=utc, **JITTER)
    assert jittered.summary == plain.summary
    assert jittered.description == f"{plain.description}, jittered by 0:35:22"
    multiple = MultipleCronTriggerTimetable(DAILY, "0 12 * * *", timezone=utc, **JITTER)
    assert multiple.description.count("jittered by") == 1
    assert multiple.description.endswith(", jittered by 0:35:22")

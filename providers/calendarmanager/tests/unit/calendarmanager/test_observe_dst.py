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
"""The 'observe daylight saving time' choice on every timetable."""

from __future__ import annotations

import json

import pendulum
import pytest
from pendulum import Time

from airflow.providers.calendarmanager.timetables import (
    BusinessDayTimetable,
    ValidDayTimetable,
    WeekDayTimetable,
    store,
)
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable, upcoming_runs

from unit.calendarmanager.conftest import assert_contiguous_and_increasing, run_catchup


def daily(zone, observe_dst, times=(8, 0)):
    return WeekDayTimetable(
        dag_id="x",
        days_of_the_week=list(range(7)),
        times=[Time(*times)],
        timezone=zone,
        observe_dst=observe_dst,
    )


def utc_of_first_run_on(tt, year, month, day):
    start = pendulum.datetime(year, month, day, tz="UTC").subtract(days=1)
    for interval in run_catchup(tt, start, 4):
        end = interval.end.in_timezone("UTC")
        if (end.year, end.month) == (year, month) and abs(
            (end - pendulum.datetime(year, month, day, tz="UTC")).total_seconds()
        ) < 86400 * 1.5:
            return end
    raise AssertionError("no run near that day")


@pytest.mark.parametrize(
    ("zone", "when", "observed", "standard"),
    [
        ("America/Chicago", (2026, 7, 1), "13:00", "14:00"),  # summer: DST is UTC-5, standard UTC-6
        ("America/Chicago", (2026, 1, 15), "14:00", "14:00"),  # winter: the same either way
        ("Europe/Berlin", (2026, 7, 1), "06:00", "07:00"),
        ("Europe/Berlin", (2026, 1, 15), "07:00", "07:00"),
        (
            "Australia/Sydney",
            (2026, 12, 15),
            "21:00",
            "22:00",
        ),  # southern summer: DST is UTC+11, standard UTC+10
        ("Asia/Kolkata", (2026, 7, 1), "02:30", "02:30"),  # no DST: no difference
    ],
)
def test_08_00_local_is_which_utc_instant_with_and_without_dst(zone, when, observed, standard):
    with_dst = utc_of_first_run_on(daily(zone, True), *when)
    without = utc_of_first_run_on(daily(zone, False), *when)
    assert (with_dst.format("HH:mm"), without.format("HH:mm")) == (observed, standard)


def test_without_dst_the_utc_instant_never_moves_across_either_clock_change():
    tt = daily("America/Chicago", False, (8, 0))
    intervals = run_catchup(tt, pendulum.datetime(2026, 2, 1, tz="UTC"), 300)
    assert_contiguous_and_increasing(intervals)
    assert {i.end.in_timezone("UTC").format("HH:mm") for i in intervals} == {
        "14:00"
    }  # 08:00 at the fixed UTC-6
    assert {i.end.in_timezone("UTC").offset for i in intervals} == {0}


def test_with_dst_the_utc_instant_moves_by_one_hour_at_the_changes():
    tt = daily("America/Chicago", True, (8, 0))
    intervals = run_catchup(tt, pendulum.datetime(2026, 2, 1, tz="UTC"), 300)
    assert {i.end.in_timezone("UTC").format("HH:mm") for i in intervals} == {"13:00", "14:00"}


def test_without_dst_there_is_no_missing_or_repeated_hour():
    """At 01:30 and 02:30 local, the days of the clock changes are ordinary days when the zone stays on standard time."""
    for times, day in (((1, 30), (2026, 11, 1)), ((2, 30), (2026, 3, 8))):
        runs = run_catchup(
            daily("America/Chicago", False, times),
            pendulum.datetime(2026, 10, 25, tz="UTC").subtract(days=240 if day[1] == 3 else 0),
            400,
        )
        on_day = [
            i.end
            for i in runs
            if (i.end.in_timezone("UTC") + pendulum.duration(hours=-6)).date() == pendulum.date(*day)
        ]
        assert len(on_day) == 1
        local = on_day[0].in_timezone("UTC") + pendulum.duration(hours=-6)
        assert (local.hour, local.minute) == times  # exactly the time asked for, no shift into the next hour


@pytest.mark.parametrize(
    ("cls", "args"),
    [
        (WeekDayTimetable, dict(days_of_the_week=[0], times=[Time(8, 0)])),
        (ValidDayTimetable, dict(valid_indices=[1], time=Time(8, 0))),
        (BusinessDayTimetable, dict(business_days_index=[1], hour=8)),
    ],
)
def test_every_original_timetable_takes_the_zone_and_the_choice_and_round_trips_them(cls, args):
    tt = cls(dag_id="x", timezone="Europe/Berlin", observe_dst=False, **args)
    data = tt.serialize()
    assert data["timezone"] == "Europe/Berlin"
    assert data["observe_dst"] is False
    restored = cls.deserialize(json.loads(json.dumps(data)))
    assert restored.serialize() == data
    assert cls(dag_id="x", **args).serialize()["observe_dst"] is True  # the default observes DST
    assert cls(dag_id="x", **args).serialize()["timezone"] == "UTC"  # and no zone means UTC


def test_an_unknown_zone_is_refused_with_a_message():
    with pytest.raises(ValueError, match="unknown"):
        daily("Mars/Base", True)


def test_a_dag_stored_before_the_choice_existed_still_loads_observing_dst():
    data = {"dag_id": "x", "timezone": "Europe/Berlin", "holidays_filepath": "holidays.json", "check_holiday": False,
            "days_of_the_week": [0], "times": ["08:00:00"], "week_interval": 1, "week_offset": 0}  # fmt: skip
    assert WeekDayTimetable.deserialize(data)._observe_dst is True


def test_a_saved_schedule_follows_the_zone_and_the_choice_even_after_an_edit(volume):
    base = {
        "name": "tz_demo",
        "times": ["08:00"],
        "rule": {"type": "weekly", "days": [0, 1, 2, 3, 4, 5, 6]},
        "timezone": "Europe/Berlin",
    }
    store.save_schedule({**base, "observe_dst": True})
    tt = NamedScheduleTimetable("tz_demo")
    start = pendulum.datetime(2026, 7, 1, tz="UTC")
    assert upcoming_runs(tt, 1, start=start)[0].startswith("2026-07-01T08:00:00+02:00")
    store.save_schedule({**base, "observe_dst": False})
    assert upcoming_runs(tt, 1, start=start)[0].startswith(
        "2026-07-01T08:00:00+01:00"
    )  # standard time all year
    assert tt.summary.endswith("(standard time all year, UTC+01:00)")
    assert tt.serialize() == {"name": "tz_demo"}


def test_the_zone_and_choice_are_validated_when_saving(volume):
    ok = {"name": "v", "times": ["08:00"], "rule": {"type": "weekly", "days": [0]}}
    for bad, message in (
        ({"timezone": "Mars/Base"}, "not a known time zone"),
        ({"observe_dst": "yes"}, "true or false"),
    ):
        with pytest.raises(store.ScheduleError, match=message):
            store.validate_definition({**ok, **bad})
    assert store.validate_definition(ok)["timezone"] == "UTC"
    assert store.validate_definition(ok)["observe_dst"] is True

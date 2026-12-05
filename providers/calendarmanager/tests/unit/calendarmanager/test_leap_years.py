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
"""
Leap years and the long run, over a century, with the clock frozen (time-machine, the faster equivalent of freezegun,
which pendulum and Airflow honour). Only timetables no cron expression can express.

Leap years: 2000 is one (divisible by 400), 2100 is not (divisible by 100), every 4th year between is. Expectations come
from the standard library or arithmetic written here, never from the plugin's own code.
"""

from __future__ import annotations

import calendar
import datetime as dt
import itertools
import zoneinfo

import pendulum
import pytest
import time_machine
from pendulum import Time

from airflow.providers.calendarmanager.timetables import (
    BusinessDayTimetable,
    ValidDayTimetable,
    WeekDayTimetable,
    holiday_rules,
    store,
)
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable
from airflow.timetables.base import TimeRestriction

from unit.calendarmanager.conftest import run_catchup, use_database

YEARS = range(2000, 2101)  # 101 years: 25 leap years, 2100 not one


def is_leap(year: int) -> bool:
    return year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)


@pytest.fixture
def database(monkeypatch, request):
    use_database(monkeypatch, request)


def named(name, rule, times=("12:00",), timezone="UTC", **extra):
    store.save_schedule({"name": name, "timezone": timezone, "times": list(times), "rule": rule, **extra})
    return NamedScheduleTimetable(name)


def run_days(tt, start, count):
    return [i.end.in_timezone(tt._timezone).date() for i in run_catchup(tt, start, count)]


def test_the_rule_this_file_relies_on():
    assert [y for y in (1900, 2000, 2024, 2025, 2100, 2400) if is_leap(y)] == [2000, 2024, 2400]
    assert all(is_leap(y) == calendar.isleap(y) for y in range(1800, 2500))


# -- February, every year of a century ----------------------------------------------------------------------------------


def test_the_last_day_of_february_is_the_29th_only_in_leap_years(database):
    tt = named("feb_last", {"type": "monthly", "days": [1], "from_end": True, "months": [2]})
    got = run_days(tt, pendulum.datetime(2000, 1, 1, tz="UTC"), len(YEARS))
    assert got == [dt.date(y, 2, 29 if is_leap(y) else 28) for y in YEARS]


def test_the_second_to_last_day_of_february_follows_the_leap_year(database):
    tt = named(
        "feb_second_last",
        {"type": "monthly", "days": [2], "from_end": True, "months": [2]},
        times=["23:30"],
        timezone="Asia/Tokyo",
    )
    got = run_days(tt, pendulum.datetime(2000, 1, 1, tz="UTC"), len(YEARS))
    assert got == [dt.date(y, 2, 28 if is_leap(y) else 27) for y in YEARS]


def test_the_29th_of_february_runs_only_in_leap_years_and_skips_2100(database):
    tt = named("leap_day", {"type": "monthly", "days": [29], "months": [2]})
    got = run_days(tt, pendulum.datetime(2000, 1, 1, tz="UTC"), 25)
    assert got == [dt.date(y, 2, 29) for y in YEARS if is_leap(y)]
    assert got[-1] == dt.date(2096, 2, 29)
    # 2100 is not a leap year: the next run is 8 years later
    assert run_days(tt, pendulum.datetime(2096, 3, 1, tz="UTC"), 1) == [dt.date(2104, 2, 29)]


def test_the_last_business_day_of_february_with_a_leap_day_holiday(database):
    store.save_holidays([{"name": "Leap day closure", "rule": {"type": "fixed", "month": 2, "day": 29}}])
    tt = named("feb_close", {"type": "business", "index": [1], "from_end": True, "months": [2]}, times=["18:00"],
               timezone="America/New_York", skip_holidays=True)  # fmt: skip

    def expected(year):  # the last Monday-Friday of February that is not 29 February
        day = dt.date(year, 2, 29 if is_leap(year) else 28)
        while day.weekday() >= 5 or (day.month, day.day) == (2, 29):
            day -= dt.timedelta(days=1)
        return day

    got = run_days(tt, pendulum.datetime(2000, 1, 1, tz="UTC"), len(YEARS))
    assert got == [expected(y) for y in YEARS]
    assert (
        sum(1 for y in YEARS if is_leap(y) and dt.date(y, 2, 29).weekday() < 5) >= 15
    )  # the holiday mattered often


def test_a_29_february_holiday_exists_only_in_leap_years():
    leap_day = holiday_rules.validate_holidays(
        [{"name": "Leap day", "rule": {"type": "fixed", "month": 2, "day": 29}}]
    )
    assert [y for y in YEARS if holiday_rules.holiday_dates(leap_day, y)] == [y for y in YEARS if is_leap(y)]


# -- the clock frozen at the end of February ------------------------------------------------------------------------------


@pytest.mark.parametrize("year", [2023, 2024, 2025, 2026, 2027, 2028, 2032, 2096, 2100])
def test_with_the_clock_frozen_on_28_february_the_next_month_end_run_is_tonight_or_tomorrow(database, year):
    tt = named("feb_end", {"type": "monthly", "days": [1], "from_end": True}, times=["23:30"])
    restriction = TimeRestriction(
        earliest=pendulum.datetime(2000, 1, 1, tz="UTC"), latest=None, catchup=False
    )
    with time_machine.travel(pendulum.datetime(year, 2, 28, 12, 0, tz="UTC").timestamp(), tick=False):
        info = tt.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
        assert pendulum.now("UTC").date() == dt.date(
            year, 2, 28
        )  # the frozen clock is what the timetable sees
    expected_day = dt.date(year, 2, 29) if is_leap(year) else dt.date(year, 2, 28)
    assert info.run_after == pendulum.datetime(
        expected_day.year, expected_day.month, expected_day.day, 23, 30, tz="UTC"
    )


@pytest.mark.parametrize("year", [2024, 2028, 2096])
def test_with_the_clock_frozen_on_29_february_its_run_is_due_and_the_next_is_a_month_later(database, year):
    tt = named("feb_end", {"type": "monthly", "days": [1], "from_end": True}, times=["23:30"])
    slot = pendulum.datetime(year, 2, 29, 23, 30, tz="UTC")
    assert tt.is_run_time(slot)
    assert not tt.is_run_time(pendulum.datetime(year, 2, 28, 23, 30, tz="UTC"))
    restriction = TimeRestriction(
        earliest=pendulum.datetime(2000, 1, 1, tz="UTC"), latest=None, catchup=False
    )
    with time_machine.travel(
        slot.add(seconds=1).timestamp(), tick=False
    ):  # one second after the slot, no run yet
        info = tt.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
        assert info.data_interval.end == slot  # still due: the scheduler creates it
        nxt = tt.next_dagrun_info(last_automated_data_interval=info.data_interval, restriction=restriction)
    assert nxt.data_interval.end == pendulum.datetime(year, 3, 31, 23, 30, tz="UTC")


# -- the original timetables, over the century ----------------------------------------------------------------------------


def test_valid_day_counted_from_the_end_of_february_over_a_century():
    tt = ValidDayTimetable(
        dag_id="x", valid_indices=[1], time=Time(6), months=[2], from_end=True, timezone="UTC"
    )
    got = run_days(tt, pendulum.datetime(2000, 1, 1, tz="UTC"), len(YEARS))
    assert got == [dt.date(y, 2, 29 if is_leap(y) else 28) for y in YEARS]


def test_business_day_counted_from_the_end_of_february_over_a_century():
    tt = BusinessDayTimetable(
        dag_id="x", business_days_index=[1], hour=18, months=[2], from_end=True, timezone="UTC"
    )

    def last_weekday(year):
        day = dt.date(year, 2, 29 if is_leap(year) else 28)
        while day.weekday() >= 5:
            day -= dt.timedelta(days=1)
        return day

    got = run_days(tt, pendulum.datetime(2000, 1, 1, tz="UTC"), len(YEARS))
    assert got == [last_weekday(y) for y in YEARS]


# -- the long run -----------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("interval", [2, 3])
def test_every_n_weeks_keeps_its_rhythm_for_a_century_of_53_week_years(interval):
    tt = WeekDayTimetable(
        dag_id="x", days_of_the_week=[4], times=[Time(17)], week_interval=interval, timezone="Europe/London"
    )
    weeks_53 = [y for y in YEARS if dt.date(y, 12, 28).isocalendar()[1] == 53]
    assert len(weeks_53) >= 17  # 2004, 2009, 2015, 2020, 2026, 2032, ...
    count = len(YEARS) * 52 // interval
    got = run_days(tt, pendulum.datetime(2000, 1, 1, tz="UTC"), count)
    assert got[-1].year >= 2099
    assert {(b - a).days for a, b in itertools.pairwise(got)} == {7 * interval}


def test_weekday_mornings_stay_at_0800_local_through_the_2007_us_rule_change():
    """US daylight saving rules changed in 2007 (second Sunday of March to first Sunday of November)."""
    chicago = zoneinfo.ZoneInfo("America/Chicago")
    tt = WeekDayTimetable(
        dag_id="x", days_of_the_week=[0, 2, 4], times=[Time(8)], week_interval=2, timezone="America/Chicago"
    )
    for interval in run_catchup(tt, pendulum.datetime(2005, 1, 1, tz="UTC"), 3 * 26 * 6):  # six years
        end = interval.end
        local = dt.datetime.fromtimestamp(end.timestamp(), tz=chicago)
        assert (local.hour, local.minute) == (8, 0), end
        assert end.in_timezone("America/Chicago").utcoffset() == local.utcoffset()


# -- calculated holidays over three centuries -------------------------------------------------------------------------------


def western_easter(year):  # Meeus/Jones/Butcher, written independently of dateutil
    a, b, c = year % 19, year // 100, year % 100
    d, e, f = b // 4, b % 4, (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    lq = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * lq) // 451
    return dt.date(year, (h + lq - 7 * m + 114) // 31, (h + lq - 7 * m + 114) % 31 + 1)


def orthodox_easter(year):  # Meeus Julian computus, converted to the Gregorian calendar (valid 1900-2099)
    a, b, c = year % 4, year % 7, year % 19
    d = (19 * c + 15) % 30
    e = (2 * a + 4 * b - d + 34) % 7
    month, day = divmod(d + e + 114, 31)
    return dt.date(year, month, day + 1) + dt.timedelta(days=13)


def test_easter_based_holidays_from_1900_to_2200():
    rules = [
        {"name": "Good Friday", "rule": {"type": "easter", "offset": -2, "calendar": "western"}},
        {"name": "Orthodox Easter", "rule": {"type": "easter", "offset": 0, "calendar": "orthodox"}},
    ]
    rules = holiday_rules.validate_holidays(rules)  # as the page saves them
    for year in range(1900, 2201):
        days = holiday_rules.holiday_dates(rules, year)
        good_friday = western_easter(year) - dt.timedelta(days=2)
        assert days.get(good_friday), year
        assert "Good Friday" in days[good_friday], year
        if year < 2100:
            assert "Orthodox Easter" in days.get(orthodox_easter(year), []), year


def test_nth_weekday_holidays_from_1900_to_2200():
    rules = [
        {"name": "Thanksgiving", "rule": {"type": "nth_weekday", "month": 11, "weekday": 3, "nth": 4}},
        {"name": "Memorial Day", "rule": {"type": "nth_weekday", "month": 5, "weekday": 0, "nth": -1}},
    ]
    rules = holiday_rules.validate_holidays(rules)  # as the page saves them
    for year in range(1900, 2201):
        thursdays = [d for d in range(1, 31) if dt.date(year, 11, d).weekday() == 3]
        mondays = [d for d in range(1, 32) if dt.date(year, 5, d).weekday() == 0]
        assert holiday_rules.holiday_dates(rules, year) == {
            dt.date(year, 11, thursdays[3]): ["Thanksgiving"], dt.date(year, 5, mondays[-1]): ["Memorial Day"]
        }, year  # fmt: skip


def test_new_year_observed_on_the_nearest_weekday_crosses_into_the_previous_year():
    rules = holiday_rules.validate_holidays(
        [
            {
                "name": "New Year",
                "rule": {"type": "fixed", "month": 1, "day": 1, "observance": "nearest_weekday"},
            }
        ]
    )
    for year in range(1900, 2200):
        first = dt.date(year + 1, 1, 1)
        if first.weekday() == 5:  # a Saturday New Year is observed on Friday 31 December of the year before
            assert dt.date(year, 12, 31) in holiday_rules.holiday_dates(rules, year), year

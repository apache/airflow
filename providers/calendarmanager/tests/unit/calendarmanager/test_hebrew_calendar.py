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
"""The Hebrew calendar helper used to generate the Israeli holiday table: checked against known dates and rules."""

from __future__ import annotations

import datetime

import pytest

from airflow.providers.calendarmanager.timetables import hebrew as hc

D = datetime.date


@pytest.mark.parametrize(
    ("year", "month", "day", "expected"),
    [
        (5786, 7, 1, D(2025, 9, 23)),  # Rosh Hashanah
        (5787, 7, 1, D(2026, 9, 12)),
        (5787, 7, 10, D(2026, 9, 21)),  # Yom Kippur
        (5785, 1, 15, D(2025, 4, 13)),  # first day of Passover
        (5786, 1, 15, D(2026, 4, 2)),
        (5786, 3, 6, D(2026, 5, 22)),  # Shavuot
    ],
)
def test_known_hebrew_dates(year, month, day, expected):
    assert hc.to_date(year, month, day) == expected


def test_the_year_follows_the_nineteen_year_cycle():
    leap = [y for y in range(5780, 5799) if hc.is_leap_year(y)]
    assert len(leap) == 7  # 7 leap years in every 19
    assert all(hc.last_month_of_year(y) == (13 if y in leap else 12) for y in range(5780, 5799))


def test_year_and_month_lengths_are_consistent_for_two_hundred_years():
    for year in range(5700, 5900):
        length = hc.days_in_year(year)
        assert length in ((383, 384, 385) if hc.is_leap_year(year) else (353, 354, 355)), year
        assert (
            sum(hc.last_day_of_month(year, m) for m in range(1, hc.last_month_of_year(year) + 1)) == length
        ), year
        # The new year follows without a gap or an overlap.
        end = hc.to_ordinal(year, 6, hc.last_day_of_month(year, 6))
        assert end + 1 == hc.new_year(year + 1), year


def test_rosh_hashanah_never_falls_on_a_sunday_wednesday_or_friday():
    for year in range(5700, 5900):
        assert hc.to_date(year, 7, 1).weekday() not in (6, 2, 4), year


def test_gregorian_dates_gives_one_day_per_year_for_a_festival():
    for year in range(2026, 2047):
        assert len(hc.gregorian_dates(7, 1, 0, year)) == 1
        assert hc.gregorian_dates(7, 1, 0, year)[0].month in (9, 10)
        assert len(hc.gregorian_dates(1, 15, 0, year)) == 1
        assert hc.gregorian_dates(1, 15, 0, year)[0].month in (3, 4)


def test_purim_falls_in_adar_ii_of_a_leap_year_and_in_adar_otherwise():
    assert hc.gregorian_dates(13, 14, 0, 2024) == [D(2024, 3, 24)]  # 5784 is a leap year: Adar II
    assert hc.gregorian_dates(12, 14, 0, 2026) == [D(2026, 3, 3)]  # 5786 is not
    assert hc.gregorian_dates(13, 14, 0, 2027) == [D(2027, 3, 23)]  # 5787 is
    assert hc.gregorian_dates(13, 14, 0, 2026) == []  # no Adar II in 5786


def test_the_festivals_match_an_independent_library_for_every_year_it_covers():
    holidays = pytest.importorskip("holidays")
    ref = set(holidays.country_holidays("IL", years=range(2022, 2036)))
    festivals = [(7, 1), (7, 2), (7, 10), (7, 15), (7, 22), (1, 15), (1, 21), (3, 6)]
    for year in range(2022, 2036):
        for month, day in festivals:
            assert set(hc.gregorian_dates(month, day, 0, year)) <= ref, (year, month, day)

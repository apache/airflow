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
The lunisolar calendar and solar terms (lunisolar.py), checked against independent implementations over 1901-2099:
lunar_python (Chinese calendar and solar terms), korean-lunar-calendar (Korean), and python-holidays (Vietnamese Tết,
Japan's equinox days). Those are test-only dependencies (requirements-dev.txt); the plugin needs none.
"""

from __future__ import annotations

import datetime as dt

import pytest

from airflow.providers.calendarmanager.timetables import lunisolar as L

D = dt.date


# -- facts that need no reference library ---------------------------------------------------------------------------------


def test_well_known_dates():
    assert [L.lunar_new_year(y) for y in (2024, 2025, 2026, 2027)] == [
        D(2024, 2, 10),
        D(2025, 1, 29),
        D(2026, 2, 17),
        D(2027, 2, 6),
    ]
    assert [L.lunar_to_gregorian(y, 8, 15) for y in (2024, 2025, 2026)] == [
        D(2024, 9, 17),
        D(2025, 10, 6),
        D(2026, 9, 25),
    ]
    assert [L.lunar_to_gregorian(y, 5, 5) for y in (2024, 2025, 2026)] == [
        D(2024, 6, 10),
        D(2025, 5, 31),
        D(2026, 6, 19),
    ]
    assert [L.solar_term_date(y, "qingming") for y in (2024, 2025, 2026)] == [
        D(2024, 4, 4),
        D(2025, 4, 4),
        D(2026, 4, 5),
    ]


def test_leap_months_including_2033():
    def leap(year):
        return [m for m, is_leap, _ in L._months_of_year(year, 8) if is_leap]

    assert leap(2023) == [2]
    assert leap(2025) == [6]
    assert leap(2026) == []
    assert leap(2033) == [11]  # the "2033 problem": simple rules wrongly give a leap 7th month


def test_the_calendars_differ_by_time_zone():
    assert L.lunar_new_year(2030, "vietnamese") == D(2030, 2, 2)
    assert L.lunar_new_year(2030, "chinese") == D(2030, 2, 3)
    assert L.lunar_new_year(1985, "vietnamese") == D(1985, 1, 21)
    assert L.lunar_new_year(1985, "chinese") == D(1985, 2, 20)


def test_a_day_a_short_month_does_not_have_is_none():
    lengths = {L.lunar_to_gregorian(2026, m, 30) is None for m in range(1, 13)}
    assert lengths == {True, False}  # some months have 29 days, some 30


# -- against independent implementations ---------------------------------------------------------------------------------

FESTIVALS = [
    (1, 1),
    (1, 2),
    (1, 15),
    (2, 2),
    (3, 3),
    (4, 8),
    (5, 5),
    (7, 7),
    (7, 15),
    (8, 15),
    (9, 9),
    (12, 8),
    (12, 23),
]
# The 9th month of 2057 starts at a new moon 2.4 s before midnight in Beijing (see lunisolar.py); calendars before 1929
# followed older methods (1916 New Year, so also the length of the 12th month of 1915).
KNOWN_BOUNDARY = {(2057, 9), (1916, 1), (1915, 12)}


def test_chinese_calendar_against_lunar_python_1901_2099():
    lunar_python = pytest.importorskip("lunar_python")

    def reference(year, month, day):
        try:
            s = lunar_python.Lunar.fromYmd(year, month, day).getSolar()
        except Exception:
            return None
        return D(s.getYear(), s.getMonth(), s.getDay())

    differences = set()
    for year in range(1901, 2100):
        for month, day in FESTIVALS:
            if L.lunar_to_gregorian(year, month, day) != reference(year, month, day):
                differences.add((year, month))
        if L.lunar_to_gregorian(year, 12, 30) != reference(
            year, 12, 30
        ):  # the 12th month's length decides New Year's Eve
            differences.add((year, 12))
    assert differences == KNOWN_BOUNDARY


def test_solar_terms_used_by_holidays_against_lunar_python_1901_2099():
    lunar_python = pytest.importorskip("lunar_python")
    names = {
        "qingming": "清明"
    }  # the solar term that is a holiday in China (Japan's equinox days are checked below)
    for year in range(1901, 2100):
        table = lunar_python.Lunar.fromYmd(year, 6, 1).getJieQiTable()
        for key, chinese in names.items():
            s = table[chinese]
            assert L.solar_term_date(year, key) == D(s.getYear(), s.getMonth(), s.getDay()), (year, key)


def test_korean_calendar_against_korean_lunar_calendar_1901_2049():
    module = pytest.importorskip("korean_lunar_calendar")
    calendar = module.KoreanLunarCalendar()
    for year in range(1901, 2050):
        for month, day in ((1, 1), (1, 2), (4, 8), (8, 14), (8, 15), (8, 16)):
            calendar.setLunarDate(year, month, day, False)
            assert L.lunar_to_gregorian(year, month, day, "korean") == D.fromisoformat(
                calendar.SolarIsoFormat()
            ), (year, month, day)


def test_vietnamese_tet_against_python_holidays_1980_2099():
    holidays = pytest.importorskip("holidays")
    hung_kings_years = 0
    for year in range(1980, 2100):
        days = holidays.Vietnam(years=year, language="en_US")
        tet = [d for d, name in days.items() if name == "Lunar New Year"]
        assert tet, year
        assert L.lunar_new_year(year, "vietnamese") == min(tet), year
        hung_kings = [
            d for d, name in days.items() if name == "Hung Kings' Commemoration Day"
        ]  # lunar 3/10, since 2007
        if hung_kings:
            hung_kings_years += 1
            assert L.lunar_to_gregorian(year, 3, 10, "vietnamese") == min(hung_kings), year
    assert hung_kings_years >= 90


def test_japans_equinox_days_against_python_holidays_1949_2099():
    holidays = pytest.importorskip("holidays")
    for year in range(1949, 2100):
        days = {name: d for d, name in holidays.Japan(years=year, language="en_US").items()}
        assert L.solar_term_date(year, "spring_equinox", "japanese") == days["Vernal Equinox Day"], year
        assert L.solar_term_date(year, "autumn_equinox", "japanese") == days["Autumnal Equinox Day"], year

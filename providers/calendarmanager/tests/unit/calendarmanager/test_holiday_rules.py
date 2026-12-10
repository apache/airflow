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
"""Holidays as rules: fixed days and calculated days, checked against real dates."""

from __future__ import annotations

import datetime

import pytest

from airflow.providers.calendarmanager.timetables import holiday_rules as hr
from airflow.providers.calendarmanager.timetables.holiday_catalog import catalog

D = datetime.date


def fixed(month, day, observance="none", **extra):
    return hr.validate_holiday(
        {
            "name": "h",
            "rule": {"type": "fixed", "month": month, "day": day, "observance": observance, **extra},
        }
    )


def nth(month, weekday, n, **extra):
    return hr.validate_holiday(
        {"name": "h", "rule": {"type": "nth_weekday", "month": month, "weekday": weekday, "nth": n, **extra}}
    )


def easter(offset, calendar="western"):
    return hr.validate_holiday(
        {"name": "h", "rule": {"type": "easter", "offset": offset, "calendar": calendar}}
    )


def on(holiday, year):
    return hr.date_for_year(holiday, year)


def test_a_fixed_holiday_is_the_same_day_every_year_and_stays_on_a_weekend_when_asked_to():
    christmas = fixed(12, 25)
    assert [on(christmas, y) for y in (2026, 2027, 2028)] == [
        D(2026, 12, 25),
        D(2027, 12, 25),
        D(2028, 12, 25),
    ]  # Fri, Sat, Mon


@pytest.mark.parametrize(
    ("observance", "year", "expected"),
    [
        ("nearest_weekday", 2026, D(2026, 7, 3)),  # 4 July 2026 is a Saturday: Friday
        ("nearest_weekday", 2027, D(2027, 7, 5)),  # a Sunday: Monday
        ("nearest_weekday", 2028, D(2028, 7, 4)),  # a Tuesday: unchanged
        ("next_weekday", 2026, D(2026, 7, 6)),  # Saturday -> Monday
        ("next_weekday", 2027, D(2027, 7, 5)),  # Sunday -> Monday
        ("previous_weekday", 2026, D(2026, 7, 3)),  # Saturday -> Friday
        ("previous_weekday", 2027, D(2027, 7, 2)),  # Sunday -> Friday
        ("none", 2026, D(2026, 7, 4)),
    ],
)
def test_weekend_observance_options(observance, year, expected):
    assert on(fixed(7, 4, observance), year) == expected


def test_a_weekend_shift_can_cross_new_year():
    new_year = fixed(1, 1, "nearest_weekday")  # 1 Jan 2028 is a Saturday: observed on Friday 31 Dec 2027
    assert D(2027, 12, 31) in hr.holiday_dates([new_year], 2027)
    assert D(2028, 1, 1) not in hr.holiday_dates([new_year], 2028)
    assert hr.holiday_dates([new_year], 2028) == {}  # 1 Jan 2029 is a Monday, so it stays in 2029
    assert hr.expand([new_year], D(2027, 12, 1), D(2028, 1, 31)) == [{"date": "2027-12-31", "name": "h"}]


@pytest.mark.parametrize(
    ("holiday", "year", "expected"),
    [
        (nth(11, 3, 4), 2026, D(2026, 11, 26)),  # the 4th Thursday of November
        (nth(11, 3, 4), 2027, D(2027, 11, 25)),
        (nth(5, 0, -1), 2026, D(2026, 5, 25)),  # the last Monday of May
        (nth(5, 0, -1), 2027, D(2027, 5, 31)),
        (nth(9, 0, 1), 2026, D(2026, 9, 7)),  # the first Monday of September
        (nth(2, 4, -1), 2028, D(2028, 2, 25)),  # the last Friday of a leap February
        (nth(1, 0, 3), 2026, D(2026, 1, 19)),
        (nth(10, 0, 2), 2026, D(2026, 10, 12)),
        (nth(2, 0, 5), 2026, None),  # February 2026 has no 5th Monday: no holiday that year
        (nth(2, 0, 5), 2028, None),
        (nth(8, 0, 5), 2026, D(2026, 8, 31)),  # but August 2026 has a 5th Monday
    ],
)
def test_calculated_nth_weekday_holidays(holiday, year, expected):
    assert on(holiday, year) == expected


@pytest.mark.parametrize(
    ("offset", "calendar", "year", "expected"),
    [
        (0, "western", 2026, D(2026, 4, 5)),  # Easter Sunday
        (-2, "western", 2026, D(2026, 4, 3)),  # Good Friday
        (1, "western", 2026, D(2026, 4, 6)),  # Easter Monday
        (39, "western", 2026, D(2026, 5, 14)),  # Ascension Day
        (50, "western", 2026, D(2026, 5, 25)),  # Whit Monday
        (0, "western", 2025, D(2025, 4, 20)),
        (0, "western", 2024, D(2024, 3, 31)),
        (0, "orthodox", 2026, D(2026, 4, 12)),  # Orthodox Easter, in the Gregorian calendar
        (0, "orthodox", 2025, D(2025, 4, 20)),  # the two coincide in 2025
        (-2, "orthodox", 2026, D(2026, 4, 10)),
    ],
)
def test_holidays_calculated_from_easter(offset, calendar, year, expected):
    assert on(easter(offset, calendar), year) == expected


def test_a_one_time_holiday_exists_only_in_its_year():
    h = hr.validate_holiday({"name": "Office closed", "rule": {"type": "date", "date": "2026-12-24"}})
    assert on(h, 2026) == D(2026, 12, 24)
    assert on(h, 2027) is None
    assert on(h, 2025) is None


def test_a_rule_can_be_limited_to_a_range_of_years():
    h = fixed(3, 17, from_year=2027, to_year=2028)
    assert [on(h, y) for y in (2026, 2027, 2028, 2029)] == [None, D(2027, 3, 17), D(2028, 3, 17), None]


def test_february_29_exists_only_in_leap_years():
    leap_day = fixed(2, 29)
    assert [on(leap_day, y) for y in (2027, 2028, 2100)] == [
        None,
        D(2028, 2, 29),
        None,
    ]  # 2100 is not a leap year


def test_holidays_between_two_days_come_in_date_order_and_include_every_year_in_the_range():
    rules = [nth(11, 3, 4), fixed(12, 25), fixed(1, 1)]
    for r, name in zip(rules, ("Thanksgiving", "Christmas", "New Year"), strict=True):
        r["name"] = name
    found = hr.expand(rules, D(2026, 11, 1), D(2027, 1, 31))
    assert found == [
        {"date": "2026-11-26", "name": "Thanksgiving"},
        {"date": "2026-12-25", "name": "Christmas"},
        {"date": "2027-01-01", "name": "New Year"},
    ]


def test_two_holidays_on_the_same_day_are_both_named():
    a, b = fixed(12, 26), fixed(12, 26)
    a["name"], b["name"] = "Boxing Day", "St Stephen's Day"
    assert hr.holiday_dates([a, b], 2026)[D(2026, 12, 26)] == ["Boxing Day", "St Stephen's Day"]


@pytest.mark.parametrize(
    ("holiday", "message"),
    [
        (None, "must be an object"),
        ({"rule": {"type": "fixed", "month": 1, "day": 1}}, "needs a name"),
        ({"name": "  ", "rule": {"type": "fixed", "month": 1, "day": 1}}, "needs a name"),
        ({"name": "x" * 101, "rule": {"type": "fixed", "month": 1, "day": 1}}, "needs a name"),
        ({"name": "x", "rule": {"type": "yearly"}}, "rule.type"),
        ({"name": "x"}, "rule.type"),
        ({"name": "x", "rule": {"type": "fixed", "month": 13, "day": 1}}, "Month must be"),
        ({"name": "x", "rule": {"type": "fixed", "month": 2, "day": 30}}, "has no day 30"),
        ({"name": "x", "rule": {"type": "fixed", "month": 4, "day": 31}}, "has no day 31"),
        (
            {"name": "x", "rule": {"type": "fixed", "month": 1, "day": 1, "observance": "sometimes"}},
            "observance must be",
        ),
        ({"name": "x", "rule": {"type": "nth_weekday", "month": 1, "weekday": 0, "nth": 6}}, "nth must be"),
        ({"name": "x", "rule": {"type": "nth_weekday", "month": 1, "weekday": 0, "nth": 0}}, "nth must be"),
        ({"name": "x", "rule": {"type": "nth_weekday", "month": 1, "weekday": 7, "nth": 1}}, "Weekday"),
        ({"name": "x", "rule": {"type": "easter", "offset": 101}}, "Days from Easter"),
        ({"name": "x", "rule": {"type": "easter", "offset": 0, "calendar": "julian"}}, "western or orthodox"),
        ({"name": "x", "rule": {"type": "date", "date": "2026-02-30"}}, "not a date"),
        (
            {
                "name": "x",
                "rule": {"type": "fixed", "month": 1, "day": 1, "from_year": 2030, "to_year": 2020},
            },
            "from_year must not",
        ),
        ({"name": "x", "rule": {"type": "fixed", "month": True, "day": 1}}, "Month must be"),
    ],
)
def test_bad_holidays_are_refused_with_a_message(holiday, message):
    with pytest.raises(hr.HolidayError, match=message):
        hr.validate_holiday(holiday)


def test_the_list_is_limited():
    one = {"name": "x", "rule": {"type": "fixed", "month": 1, "day": 1}}
    assert len(hr.validate_holidays([one] * hr.MAX_HOLIDAYS)) == hr.MAX_HOLIDAYS
    with pytest.raises(hr.HolidayError, match="at most"):
        hr.validate_holidays([one] * (hr.MAX_HOLIDAYS + 1))
    with pytest.raises(hr.HolidayError):
        hr.validate_holidays("not a list")


@pytest.mark.parametrize(
    ("holiday", "kind", "how"),
    [
        (fixed(12, 25), "Fixed date", "Fixed date: December 25 every year"),
        (
            fixed(7, 4, "nearest_weekday"),
            "Fixed date",
            "Fixed date: July 4 every year; Saturday moves to Friday, Sunday to Monday",
        ),
        (nth(11, 3, 4), "Calculated", "Calculated: the 4th Thursday of November"),
        (nth(5, 0, -1), "Calculated", "Calculated: the last Monday of May"),
        (nth(1, 0, 1), "Calculated", "Calculated: the 1st Monday of January"),
        (nth(10, 0, 2), "Calculated", "Calculated: the 2nd Monday of October"),
        (nth(9, 0, 3), "Calculated", "Calculated: the 3rd Monday of September"),
        (easter(-2), "Calculated", "Calculated from Western Easter: 2 days before Easter Sunday"),
        (easter(1), "Calculated", "Calculated from Western Easter: 1 day after Easter Sunday"),
        (easter(0, "orthodox"), "Calculated", "Calculated from Orthodox Easter: Easter Sunday itself"),
        (
            hr.validate_holiday({"name": "x", "rule": {"type": "date", "date": "2026-12-24"}}),
            "One-time",
            "One-time: 2026-12-24",
        ),
        (
            fixed(3, 17, from_year=2027, to_year=2028),
            "Fixed date",
            "Fixed date: March 17 every year (2027-2028)",
        ),
    ],
)
def test_every_holiday_says_whether_it_is_fixed_or_calculated_and_how(holiday, kind, how):
    assert hr.kind_label(holiday) == kind
    assert hr.describe(holiday) == how


# -- the optional catalogue of common definitions -------------------------------------------------------------------


def named(region, name):
    return next(h for h in catalog() if h["region"] == region and h["name"] == name)


def test_every_catalogue_entry_is_a_valid_rule_and_names_are_unique_within_a_region():
    entries = catalog()
    assert len(entries) >= 30
    assert len({(h["region"], h["name"]) for h in entries}) == len(entries)
    for h in entries:
        assert hr.validate_holiday({"name": h["name"], "rule": h["rule"]}) == {
            "name": h["name"],
            "rule": h["rule"],
        }


@pytest.mark.parametrize(
    ("region", "name", "expected"),
    [
        ("United States", "Martin Luther King Jr. Day", D(2026, 1, 19)),
        ("United States", "Presidents' Day", D(2026, 2, 16)),
        ("United States", "Memorial Day", D(2026, 5, 25)),
        ("United States", "Juneteenth", D(2026, 6, 19)),
        ("United States", "Independence Day", D(2026, 7, 3)),  # 4 July 2026 is a Saturday
        ("United States", "Labor Day", D(2026, 9, 7)),
        ("United States", "Columbus Day", D(2026, 10, 12)),
        ("United States", "Veterans Day", D(2026, 11, 11)),
        ("United States", "Thanksgiving Day", D(2026, 11, 26)),
        ("United States", "Christmas Day (observed)", D(2026, 12, 25)),
        ("United Kingdom", "Early May bank holiday", D(2026, 5, 4)),
        ("United Kingdom", "Spring bank holiday", D(2026, 5, 25)),
        ("United Kingdom", "Summer bank holiday", D(2026, 8, 31)),
        ("United Kingdom", "Boxing Day (substitute)", D(2026, 12, 28)),  # 26 Dec 2026 is a Saturday
        ("Canada", "Family Day", D(2026, 2, 16)),
        ("Canada", "Civic Holiday", D(2026, 8, 3)),
        ("Canada", "Thanksgiving", D(2026, 10, 12)),
        ("Common", "Good Friday", D(2026, 4, 3)),
        ("Common", "Easter Monday", D(2026, 4, 6)),
        ("Common", "Christmas Day", D(2026, 12, 25)),
        ("Australia", "Australia Day", D(2026, 1, 26)),
        ("Germany", "Day of German Unity", D(2026, 10, 3)),
    ],
)
def test_catalogue_entries_give_the_right_day(region, name, expected):
    assert (
        on(hr.validate_holiday({"name": name, "rule": named(region, name)["rule"]}), expected.year)
        == expected
    )


# -- lunar calendar and solar terms -----------------------------------------------------------------------------------------


def test_lunar_and_solar_term_rules_are_validated_and_described():
    eve = hr.validate_holiday(
        {"name": "Chinese New Year's Eve", "rule": {"type": "lunar", "month": 1, "day": 1, "offset": -1}}
    )
    assert eve["rule"] == {"type": "lunar", "calendar": "chinese", "month": 1, "day": 1, "offset": -1}
    assert (
        hr.describe(eve)
        == "Calculated from the Chinese lunar calendar: the day before day 1 of the 1st month (lunar New Year)"
    )
    chuseok = hr.validate_holiday(
        {"name": "Chuseok", "rule": {"type": "lunar", "calendar": "korean", "month": 8, "day": 15}}
    )
    assert hr.describe(chuseok) == "Calculated from the Korean lunar calendar: day 15 of the 8th month"
    assert hr.kind_label(chuseok) == "Calculated"
    qingming = hr.validate_holiday({"name": "Qingming", "rule": {"type": "solar_term", "term": "qingming"}})
    assert (
        hr.describe(qingming)
        == "Calculated from the sun: solar term Qingming (Clear and Bright), sun at 15°, China time (UTC+8)"
    )


@pytest.mark.parametrize(
    ("rule", "message"),
    [
        ({"type": "lunar", "month": 13, "day": 1}, "Lunar month"),
        ({"type": "lunar", "month": 1, "day": 31}, "Lunar day"),
        ({"type": "lunar", "month": 1, "day": 1, "offset": 31}, "Days before"),
        (
            {"type": "lunar", "month": 1, "day": 1, "calendar": "hebrew"},
            "calendar must be one of chinese, korean, vietnamese",
        ),
        ({"type": "solar_term", "term": "spring"}, "term must be one of"),
        ({"type": "solar_term", "term": "qingming", "calendar": "mars"}, "calendar must be one of"),
    ],
)
def test_bad_lunar_and_solar_term_rules_are_refused(rule, message):
    with pytest.raises(hr.HolidayError, match=message):
        hr.validate_holiday({"name": "x", "rule": rule})


def test_lunar_holidays_land_in_the_right_gregorian_year_including_the_eve():
    holidays = hr.validate_holidays([
        {"name": "Eve", "rule": {"type": "lunar", "month": 1, "day": 1, "offset": -1}},
        {"name": "New Year", "rule": {"type": "lunar", "month": 1, "day": 1}},
        {"name": "Winter Solstice Festival", "rule": {"type": "solar_term", "term": "winter_solstice"}},
    ])  # fmt: skip
    assert hr.holiday_dates(holidays, 2026) == {
        D(2026, 2, 16): ["Eve"],
        D(2026, 2, 17): ["New Year"],
        D(2026, 12, 22): ["Winter Solstice Festival"],
    }
    assert hr.holiday_dates(holidays, 2101) == {}  # outside the years the calendar is computed for


def test_the_page_lists_the_same_solar_terms_and_calendars_as_the_server():
    import pathlib
    import re

    from airflow.providers.calendarmanager.timetables import lunisolar

    model = (
        pathlib.Path(__file__).resolve().parents[3]
        / "src"
        / "airflow"
        / "providers"
        / "calendarmanager"
        / "plugins"
        / "www"
        / "src"
        / "model.ts"
    ).read_text()
    assert re.findall(r'\["([a-z_]+)", "[^"]+"\],', model) == [key for key, _ in lunisolar.SOLAR_TERMS]
    for calendar in lunisolar.SOLAR_TERM_ZONES:
        assert f"  {calendar}: " in model


def test_the_catalog_offers_east_asian_lunar_holidays():
    from airflow.providers.calendarmanager.timetables.holiday_catalog import catalog

    entries = {(e["region"], e["name"]): e for e in catalog()}
    assert entries[("China", "Chinese New Year (Spring Festival)")]["rule"]["type"] == "lunar"
    assert entries[("China", "Qingming Festival (Tomb-Sweeping Day)")]["rule"]["type"] == "solar_term"
    assert entries[("South Korea", "Chuseok")]["rule"]["calendar"] == "korean"
    assert entries[("Vietnam", "Tết (Lunar New Year)")]["rule"]["calendar"] == "vietnamese"
    assert entries[("Japan", "Vernal Equinox Day")]["rule"] == {
        "type": "solar_term",
        "term": "spring_equinox",
        "calendar": "japanese",
    }


# -- Hebrew calendar -----------------------------------------------------------------------------------------------------


def hebrew_rule(month, day, offset=0, **extra):
    return hr.validate_holiday(
        {"name": "h", "rule": {"type": "hebrew", "month": month, "day": day, "offset": offset, **extra}}
    )


@pytest.mark.parametrize(
    ("month", "day", "offset", "year", "expected"),
    [
        (7, 1, 0, 2026, D(2026, 9, 12)),  # Rosh Hashanah 5787
        (7, 10, 0, 2026, D(2026, 9, 21)),  # Yom Kippur 5787
        (1, 15, 0, 2026, D(2026, 4, 2)),  # Passover is in the spring of the Hebrew year that starts in 2025
        (7, 1, -1, 2026, D(2026, 9, 11)),  # the eve
    ],
)
def test_hebrew_rules_fall_on_the_known_gregorian_days(month, day, offset, year, expected):
    # a rule's year is the Gregorian year the Hebrew year starts in, so spring dates belong to the year before
    rule_year = year if month >= 7 else year - 1
    assert on(hebrew_rule(month, day, offset), rule_year) == expected


def test_a_hebrew_rule_gives_exactly_one_day_a_year_and_none_for_days_the_year_lacks():
    purim = hebrew_rule(13, 14)  # Adar II exists only in leap years
    days = [on(purim, year) for year in range(2020, 2040)]
    assert 0 < sum(d is not None for d in days) < len(days)
    assert on(purim, 2023) == D(2024, 3, 24)  # Hebrew 5784 is a leap year
    assert on(purim, 2024) is None  # 5785 is not
    assert [on(hebrew_rule(8, 30), y) is not None for y in (2023, 2024)] == [
        False,
        True,
    ]  # Marheshvan 30: some years


def test_hebrew_holidays_are_listed_in_the_calendar_year_they_fall_in():
    found = hr.holiday_dates([hebrew_rule(7, 1)], 2026)
    assert found == {D(2026, 9, 12): ["h"]}
    spring = hr.holiday_dates([hebrew_rule(1, 15)], 2026)
    assert spring == {
        D(2026, 4, 2): ["h"]
    }  # from the rule year 2025, the Hebrew year that ends in autumn 2026


def test_hebrew_rules_are_described_and_validated():
    assert hr.describe(hebrew_rule(7, 1)) == "Calculated from the Hebrew calendar: day 1 of Tishri"
    assert (
        hr.describe(hebrew_rule(1, 15, -1))
        == "Calculated from the Hebrew calendar: the day before day 15 of Nisan"
    )
    assert hr.kind_label(hebrew_rule(7, 1)) == "Calculated"
    for rule in (
        {"type": "hebrew", "month": 14, "day": 1},
        {"type": "hebrew", "month": 7, "day": 31},
        {"type": "hebrew", "month": 2, "day": 30},  # Iyar always has 29 days
        {"type": "hebrew", "month": 7, "day": 1, "offset": 99},
    ):
        with pytest.raises(hr.HolidayError):
            hr.validate_holiday({"name": "x", "rule": rule})


def test_the_page_lists_the_same_hebrew_months_as_the_server():
    import pathlib

    from airflow.providers.calendarmanager.timetables import hebrew

    model = (
        pathlib.Path(__file__).resolve().parents[3]
        / "src"
        / "airflow"
        / "providers"
        / "calendarmanager"
        / "plugins"
        / "www"
        / "src"
        / "model.ts"
    ).read_text()
    for number, name in hebrew.MONTH_NAMES.items():
        assert f'[{number}, "{name}"]' in model


def test_the_catalog_offers_the_israeli_festivals():
    entries = {e["name"]: e for e in catalog() if e["region"] == "Israel"}
    assert len(entries) == 8
    assert {e["rule"]["type"] for e in entries.values()} == {"hebrew"}
    assert on(hr.validate_holiday({"name": "x", "rule": entries["Yom Kippur"]["rule"]}), 2026) == D(
        2026, 9, 21
    )

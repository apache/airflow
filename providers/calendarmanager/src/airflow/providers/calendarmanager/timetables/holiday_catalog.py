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
Common holiday definitions that can be added with one click.

Common holiday *definitions* that a person can add to the holiday list with one click. Nothing here is applied to any
schedule until it is added, and nothing is added by default. Each is a rule in the same form as a hand-made holiday, so
adding it shows exactly how its day is found. Extend the list for other regions by adding entries.

These are conveniences, not legal calendars: check them against the calendar that applies to you.
"""

from __future__ import annotations

from typing import Any

from airflow.providers.calendarmanager.timetables.holiday_rules import validate_holiday


def _fixed(month: int, day: int, observance: str = "none") -> dict[str, Any]:
    return {"type": "fixed", "month": month, "day": day, "observance": observance}


def _nth(month: int, weekday: int, nth: int) -> dict[str, Any]:
    return {"type": "nth_weekday", "month": month, "weekday": weekday, "nth": nth}


def _easter(offset: int) -> dict[str, Any]:
    return {"type": "easter", "offset": offset, "calendar": "western"}


def _lunar(month: int, day: int, offset: int = 0, calendar: str = "chinese") -> dict[str, Any]:
    return {"type": "lunar", "calendar": calendar, "month": month, "day": day, "offset": offset}


def _hebrew(month: int, day: int, offset: int = 0) -> dict[str, Any]:
    return {"type": "hebrew", "month": month, "day": day, "offset": offset}


def _term(term: str, calendar: str = "chinese") -> dict[str, Any]:
    return {"type": "solar_term", "term": term, "calendar": calendar}


MON, THU = 0, 3

_ENTRIES: list[tuple[str, str, dict[str, Any]]] = [
    ("Common", "New Year's Day", _fixed(1, 1)),
    ("Common", "Good Friday", _easter(-2)),
    ("Common", "Easter Sunday", _easter(0)),
    ("Common", "Easter Monday", _easter(1)),
    ("Common", "Ascension Day", _easter(39)),
    ("Common", "Whit Monday", _easter(50)),
    ("Common", "May Day (1 May)", _fixed(5, 1)),
    ("Common", "Christmas Eve", _fixed(12, 24)),
    ("Common", "Christmas Day", _fixed(12, 25)),
    ("Common", "Boxing Day", _fixed(12, 26)),
    ("Common", "New Year's Eve", _fixed(12, 31)),
    ("United States", "New Year's Day (observed)", _fixed(1, 1, "nearest_weekday")),
    ("United States", "Martin Luther King Jr. Day", _nth(1, MON, 3)),
    ("United States", "Presidents' Day", _nth(2, MON, 3)),
    ("United States", "Memorial Day", _nth(5, MON, -1)),
    ("United States", "Juneteenth", _fixed(6, 19, "nearest_weekday")),
    ("United States", "Independence Day", _fixed(7, 4, "nearest_weekday")),
    ("United States", "Labor Day", _nth(9, MON, 1)),
    ("United States", "Columbus Day", _nth(10, MON, 2)),
    ("United States", "Veterans Day", _fixed(11, 11, "nearest_weekday")),
    ("United States", "Thanksgiving Day", _nth(11, THU, 4)),
    ("United States", "Christmas Day (observed)", _fixed(12, 25, "nearest_weekday")),
    ("United Kingdom", "Early May bank holiday", _nth(5, MON, 1)),
    ("United Kingdom", "Spring bank holiday", _nth(5, MON, -1)),
    ("United Kingdom", "Summer bank holiday", _nth(8, MON, -1)),
    ("United Kingdom", "Christmas Day (substitute)", _fixed(12, 25, "next_weekday")),
    ("United Kingdom", "Boxing Day (substitute)", _fixed(12, 26, "next_weekday")),
    ("Canada", "Family Day", _nth(2, MON, 3)),
    ("Canada", "Canada Day", _fixed(7, 1)),
    ("Canada", "Civic Holiday", _nth(8, MON, 1)),
    ("Canada", "Labour Day", _nth(9, MON, 1)),
    ("Canada", "Thanksgiving", _nth(10, MON, 2)),
    ("Germany", "Day of German Unity", _fixed(10, 3)),
    ("France", "Bastille Day", _fixed(7, 14)),
    ("France", "Armistice Day", _fixed(11, 11)),
    ("Australia", "Australia Day", _fixed(1, 26, "next_weekday")),
    ("Australia", "ANZAC Day", _fixed(4, 25)),
    # East Asia: lunar-calendar and solar-term holidays. Official calendars also move working days (China's make-up
    # working weekends, Korea's and Hong Kong's substitute days); add those as one-time dates when they are announced.
    ("China", "Chinese New Year's Eve", _lunar(1, 1, -1)),
    ("China", "Chinese New Year (Spring Festival)", _lunar(1, 1)),
    ("China", "Spring Festival, 2nd day", _lunar(1, 2)),
    ("China", "Spring Festival, 3rd day", _lunar(1, 3)),
    ("China", "Lantern Festival", _lunar(1, 15)),
    ("China", "Qingming Festival (Tomb-Sweeping Day)", _term("qingming")),
    ("China", "Labour Day", _fixed(5, 1)),
    ("China", "Dragon Boat Festival", _lunar(5, 5)),
    ("China", "Mid-Autumn Festival", _lunar(8, 15)),
    ("China", "National Day", _fixed(10, 1)),
    ("China", "National Day holiday, 2nd day", _fixed(10, 2)),
    ("China", "National Day holiday, 3rd day", _fixed(10, 3)),
    ("Hong Kong", "Lunar New Year's Day", _lunar(1, 1)),
    ("Hong Kong", "Second day of Lunar New Year", _lunar(1, 2)),
    ("Hong Kong", "Third day of Lunar New Year", _lunar(1, 3)),
    ("Hong Kong", "Ching Ming Festival", _term("qingming")),
    ("Hong Kong", "Buddha's Birthday", _lunar(4, 8)),
    ("Hong Kong", "Tuen Ng Festival", _lunar(5, 5)),
    ("Hong Kong", "Day following Mid-Autumn Festival", _lunar(8, 16)),
    ("Hong Kong", "Chung Yeung Festival", _lunar(9, 9)),
    ("Singapore", "Chinese New Year", _lunar(1, 1)),
    ("Singapore", "Chinese New Year, 2nd day", _lunar(1, 2)),
    ("South Korea", "Seollal (eve)", _lunar(1, 1, -1, "korean")),
    ("South Korea", "Seollal (Korean New Year)", _lunar(1, 1, 0, "korean")),
    ("South Korea", "Seollal (day after)", _lunar(1, 2, 0, "korean")),
    ("South Korea", "Buddha's Birthday", _lunar(4, 8, 0, "korean")),
    ("South Korea", "Chuseok (eve)", _lunar(8, 14, 0, "korean")),
    ("South Korea", "Chuseok", _lunar(8, 15, 0, "korean")),
    ("South Korea", "Chuseok (day after)", _lunar(8, 16, 0, "korean")),
    ("Vietnam", "Tết (New Year's Eve)", _lunar(1, 1, -1, "vietnamese")),
    ("Vietnam", "Tết (Lunar New Year)", _lunar(1, 1, 0, "vietnamese")),
    ("Vietnam", "Tết, 2nd day", _lunar(1, 2, 0, "vietnamese")),
    ("Vietnam", "Tết, 3rd day", _lunar(1, 3, 0, "vietnamese")),
    ("Vietnam", "Hung Kings' Commemoration Day", _lunar(3, 10, 0, "vietnamese")),
    # Israel: the festivals of the Hebrew calendar that are public holidays (Hebrew months: Nisan 1, Tishri 7).
    ("Israel", "Rosh Hashanah", _hebrew(7, 1)),
    ("Israel", "Rosh Hashanah, 2nd day", _hebrew(7, 2)),
    ("Israel", "Yom Kippur", _hebrew(7, 10)),
    ("Israel", "Sukkot", _hebrew(7, 15)),
    ("Israel", "Simchat Torah (Shemini Atzeret)", _hebrew(7, 22)),
    ("Israel", "Passover (first day)", _hebrew(1, 15)),
    ("Israel", "Passover (seventh day)", _hebrew(1, 21)),
    ("Israel", "Shavuot", _hebrew(3, 6)),
    ("Japan", "Vernal Equinox Day", _term("spring_equinox", "japanese")),
    ("Japan", "Autumnal Equinox Day", _term("autumn_equinox", "japanese")),
]


def catalog() -> list[dict[str, Any]]:
    """[{region, name, rule}], each validated by the same rules as a holiday saved by hand."""
    return [
        {"region": region, **validate_holiday({"name": name, "rule": rule})}
        for region, name, rule in _ENTRIES
    ]

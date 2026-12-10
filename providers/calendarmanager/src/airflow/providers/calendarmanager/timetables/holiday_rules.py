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
Holidays as rules, not as lists of dates.

Each holiday says how its day is found, so the list never runs out:

``fixed``
    The same calendar day every year (25 December), optionally moved when it falls on a weekend.
``nth_weekday``
    Calculated: a given weekday of a month by its number, or the last one (the fourth Thursday of November,
    the last Monday of May).
``easter``
    Calculated from Easter Sunday: so many days before or after (Good Friday is -2, Easter Monday +1);
    Western or Orthodox Easter.
``lunar``
    Calculated from the East Asian lunisolar calendar: day D of lunar month M, plus or minus some days
    (Chinese New Year is 1/1, its eve the day before; Mid-Autumn 8/15); Chinese, Korean or Vietnamese calendar.
``hebrew``
    Calculated from the Hebrew calendar: day D of Hebrew month M, plus or minus some days (Rosh Hashanah is
    Tishri 1, Passover Nisan 15). The Hebrew year starting in autumn of Gregorian year Y is the rule's year Y.
``solar_term``
    Calculated from the sun: the day of one of the 24 solar terms (such as Qingming, or Japan's equinox days).
``date``
    A one-time day (a closure, an event), tied to its year.

Nothing here is specific to a country or a business: the list a deployment uses is whatever its users add.
Every rule may be limited to a range of years (`from_year`, `to_year`).
"""

from __future__ import annotations

import calendar
import datetime
from typing import Any, Literal

from dateutil.easter import EASTER_ORTHODOX, EASTER_WESTERN, easter

from airflow.providers.calendarmanager.timetables import hebrew, lunisolar

NTH = (1, 2, 3, 4, 5, -1)
WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
MONTHS = list(calendar.month_name)[1:]
OBSERVANCES = {
    "none": "stay on the day, even on a weekend",
    "nearest_weekday": "Saturday moves to Friday, Sunday to Monday",
    "next_weekday": "a weekend day moves to the following Monday",
    "previous_weekday": "a weekend day moves to the preceding Friday",
}
RULE_TYPES = ("fixed", "nth_weekday", "easter", "lunar", "hebrew", "solar_term", "date")
KIND_LABELS = {"fixed": "Fixed date", "nth_weekday": "Calculated", "easter": "Calculated", "lunar": "Calculated",
               "hebrew": "Calculated", "solar_term": "Calculated", "date": "One-time"}  # fmt: skip
SOLAR_TERM_ZONE_LABELS = {"chinese": "China time (UTC+8)", "korean": "Korea time (UTC+9)", "vietnamese": "Vietnam time (UTC+7)",
                          "japanese": "Japan time (UTC+9)"}  # fmt: skip
MAX_HOLIDAYS = 500


class HolidayError(ValueError):
    """A holiday that cannot be saved; the message says what is wrong."""


def _int(value: Any, low: int, high: int, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise HolidayError(f"{what} must be a whole number from {low} to {high}; got {value!r}.")
    return value


def validate_holiday(raw: Any) -> dict[str, Any]:
    """Check one holiday and return it in its canonical form. Raises HolidayError, never anything else."""
    if not isinstance(raw, dict):
        raise HolidayError("A holiday must be an object.")
    name = raw.get("name")
    if not isinstance(name, str) or not name.strip() or len(name) > 100:
        raise HolidayError("A holiday needs a name of 1 to 100 characters.")
    rule_in = raw.get("rule")
    if not isinstance(rule_in, dict) or rule_in.get("type") not in RULE_TYPES:
        raise HolidayError(f"rule.type must be one of {', '.join(RULE_TYPES)}.")
    kind = rule_in["type"]
    rule: dict[str, Any] = {"type": kind}
    if kind == "fixed":
        month = _int(rule_in.get("month"), 1, 12, "Month")
        day = _int(rule_in.get("day"), 1, 31, "Day")
        if day > calendar.monthrange(2024, month)[1]:
            raise HolidayError(f"{MONTHS[month - 1]} has no day {day}.")
        observance = rule_in.get("observance", "none")
        if observance not in OBSERVANCES:
            raise HolidayError(f"observance must be one of {', '.join(OBSERVANCES)}.")
        rule.update(month=month, day=day, observance=observance)
    elif kind == "nth_weekday":
        nth = rule_in.get("nth")
        if nth not in NTH or isinstance(nth, bool):
            raise HolidayError("nth must be 1, 2, 3, 4, 5 or -1 (the last).")
        rule.update(
            month=_int(rule_in.get("month"), 1, 12, "Month"),
            weekday=_int(rule_in.get("weekday"), 0, 6, "Weekday (0 = Monday)"),
            nth=nth,
        )
    elif kind == "easter":
        which = rule_in.get("calendar", "western")
        if which not in ("western", "orthodox"):
            raise HolidayError("calendar must be western or orthodox.")
        rule.update(offset=_int(rule_in.get("offset"), -100, 100, "Days from Easter Sunday"), calendar=which)
    elif kind == "lunar":
        which = rule_in.get("calendar", "chinese")
        if which not in lunisolar.CALENDARS:
            raise HolidayError(f"calendar must be one of {', '.join(lunisolar.CALENDARS)}.")
        rule.update(
            calendar=which,
            month=_int(rule_in.get("month"), 1, 12, "Lunar month"),
            day=_int(rule_in.get("day"), 1, 30, "Lunar day"),
            offset=_int(rule_in.get("offset", 0), -30, 30, "Days before (-) or after (+)"),
        )
    elif kind == "hebrew":
        month = _int(rule_in.get("month"), 1, 13, "Hebrew month")
        day = _int(rule_in.get("day"), 1, 30, "Hebrew day")
        if day > 29 and month in (2, 4, 6, 10, 13):
            raise HolidayError(f"{hebrew.MONTH_NAMES[month].split(' (')[0]} has no day {day}.")
        rule.update(
            month=month,
            day=day,
            offset=_int(rule_in.get("offset", 0), -30, 30, "Days before (-) or after (+)"),
        )
    elif kind == "solar_term":
        term, which = rule_in.get("term"), rule_in.get("calendar", "chinese")
        if term not in lunisolar.SOLAR_TERM_LONGITUDE:
            raise HolidayError(f"term must be one of {', '.join(lunisolar.SOLAR_TERM_LONGITUDE)}.")
        if which not in lunisolar.SOLAR_TERM_ZONES:
            raise HolidayError(f"calendar must be one of {', '.join(lunisolar.SOLAR_TERM_ZONES)}.")
        rule.update(term=term, calendar=which)
    else:
        try:
            rule["date"] = datetime.date.fromisoformat(str(rule_in.get("date"))).isoformat()
        except ValueError:
            raise HolidayError(f"{rule_in.get('date')!r} is not a date (YYYY-MM-DD).") from None
    if kind != "date":
        for key in ("from_year", "to_year"):
            if rule_in.get(key) not in (None, ""):
                rule[key] = _int(rule_in[key], 1900, 2200, key)
        if "from_year" in rule and "to_year" in rule and rule["from_year"] > rule["to_year"]:
            raise HolidayError("from_year must not be after to_year.")
    return {"name": name.strip(), "rule": rule}


def validate_holidays(raw: Any) -> list[dict[str, Any]]:
    if not isinstance(raw, list) or len(raw) > MAX_HOLIDAYS:
        raise HolidayError(f"Holidays must be a list of at most {MAX_HOLIDAYS}.")
    return [validate_holiday(h) for h in raw]


def _observed(day: datetime.date, observance: str) -> datetime.date:
    weekday = day.weekday()
    if observance == "none" or weekday < 5:
        return day
    if observance == "nearest_weekday":
        return day - datetime.timedelta(days=1) if weekday == 5 else day + datetime.timedelta(days=1)
    if observance == "next_weekday":
        return day + datetime.timedelta(days=7 - weekday)
    return day - datetime.timedelta(days=weekday - 4)  # previous_weekday


def _nth_weekday(year: int, month: int, weekday: int, nth: int) -> datetime.date | None:
    if nth > 0:
        first = datetime.date(year, month, 1)
        day = first + datetime.timedelta(days=(weekday - first.weekday()) % 7 + 7 * (nth - 1))
        return day if day.month == month else None  # a 5th Monday that the month does not have
    last = datetime.date(year, month, calendar.monthrange(year, month)[1])
    return last - datetime.timedelta(days=(last.weekday() - weekday) % 7)


def date_for_year(holiday: dict[str, Any], year: int) -> datetime.date | None:
    """Return the day a holiday falls on for the rule's year `year`, or None."""
    rule = holiday["rule"]
    kind = rule["type"]
    if kind == "date":
        day = datetime.date.fromisoformat(rule["date"])
        return day if day.year == year else None
    if year < rule.get("from_year", 1900) or year > rule.get("to_year", 2200):
        return None
    if kind == "fixed":
        if rule["month"] == 2 and rule["day"] == 29 and not calendar.isleap(year):
            return None
        return _observed(datetime.date(year, rule["month"], rule["day"]), rule["observance"])
    if kind == "nth_weekday":
        return _nth_weekday(year, rule["month"], rule["weekday"], rule["nth"])
    if kind == "hebrew":
        hebrew_day = hebrew.date_in_rule_year(year, rule["month"], rule["day"])  # Hebrew year `year + 3761`
        return None if hebrew_day is None else hebrew_day + datetime.timedelta(days=rule["offset"])
    if kind in ("lunar", "solar_term"):
        if not lunisolar.FIRST_YEAR <= year <= lunisolar.LAST_YEAR:
            return None  # the range the calendar is computed and checked for
        if kind == "solar_term":
            return lunisolar.solar_term_date(year, rule["term"], rule["calendar"])
        lunar_day = lunisolar.lunar_to_gregorian(
            year, rule["month"], rule["day"], rule["calendar"]
        )  # lunar year `year`
        return None if lunar_day is None else lunar_day + datetime.timedelta(days=rule["offset"])
    method: Literal[1, 2, 3] = EASTER_ORTHODOX if rule["calendar"] == "orthodox" else EASTER_WESTERN  # type: ignore[assignment]
    return easter(year, method) + datetime.timedelta(days=rule["offset"])


def holiday_dates(holidays: list[dict[str, Any]], year: int) -> dict[datetime.date, list[str]]:
    """
    Return every holiday falling in a calendar year.

    Every holiday falling in calendar year `year`: {day: [names]}. Rules of the year before and after are included
    because a weekend shift can cross New Year (1 January on a Saturday observed on 31 December).
    """
    found: dict[datetime.date, list[str]] = {}
    for holiday in holidays:
        for rule_year in (year - 1, year, year + 1):
            day = date_for_year(holiday, rule_year)
            if day is not None and day.year == year:
                found.setdefault(day, []).append(holiday["name"])
    return found


def expand(holidays: list[dict[str, Any]], start: datetime.date, end: datetime.date) -> list[dict[str, str]]:
    """Return the holidays between two days, in date order."""
    out: list[dict[str, str]] = []
    for year in range(start.year, end.year + 1):
        for day, names in holiday_dates(holidays, year).items():
            if start <= day <= end:
                out.extend({"date": day.isoformat(), "name": n} for n in names)
    return sorted(out, key=lambda h: (h["date"], h["name"]))


def _ordinal(n: int) -> str:
    return (
        "last"
        if n == -1
        else f"{n}{'th' if 10 <= n % 100 <= 20 else {1: 'st', 2: 'nd', 3: 'rd'}.get(n % 10, 'th')}"
    )


def describe(holiday: dict[str, Any]) -> str:
    """How the day is found, in words (shown beside every holiday so nobody has to guess)."""
    rule = holiday["rule"]
    kind = rule["type"]
    if kind == "date":
        return f"One-time: {rule['date']}"
    if kind == "fixed":
        text = f"Fixed date: {MONTHS[rule['month'] - 1]} {rule['day']} every year"
        if rule["observance"] != "none":
            text += f"; {OBSERVANCES[rule['observance']]}"
    elif kind == "nth_weekday":
        text = f"Calculated: the {_ordinal(rule['nth'])} {WEEKDAYS[rule['weekday']]} of {MONTHS[rule['month'] - 1]}"
    elif kind == "lunar":
        label = lunisolar.CALENDAR_LABELS[rule["calendar"]]
        day = f"day {rule['day']} of the {_ordinal(rule['month'])} month"
        if (rule["month"], rule["day"]) == (1, 1):
            day += " (lunar New Year)"
        offset = rule["offset"]
        if offset:
            day = f"{'the day' if abs(offset) == 1 else f'{abs(offset)} days'} {'before' if offset < 0 else 'after'} {day}"
        text = f"Calculated from the {label} lunar calendar: {day}"
    elif kind == "hebrew":
        month = hebrew.MONTH_NAMES[rule["month"]].split(" (")[0]
        day = f"day {rule['day']} of {month}"
        offset = rule["offset"]
        if offset:
            day = f"{'the day' if abs(offset) == 1 else f'{abs(offset)} days'} {'before' if offset < 0 else 'after'} {day}"
        text = f"Calculated from the Hebrew calendar: {day}"
    elif kind == "solar_term":
        degrees = lunisolar.SOLAR_TERM_LONGITUDE[rule["term"]]
        text = (
            f"Calculated from the sun: solar term {lunisolar.SOLAR_TERM_LABELS[rule['term']]}, sun at {degrees}°, "
            f"{SOLAR_TERM_ZONE_LABELS[rule['calendar']]}"
        )
    else:
        offset, which = rule["offset"], rule["calendar"].capitalize()
        when = (
            "Easter Sunday itself"
            if offset == 0
            else f"{abs(offset)} day{'s' if abs(offset) != 1 else ''} {'before' if offset < 0 else 'after'} Easter Sunday"
        )
        text = f"Calculated from {which} Easter: {when}"
    if "from_year" in rule or "to_year" in rule:
        text += f" ({rule.get('from_year', '')}-{rule.get('to_year', '')})"
    return text


def kind_label(holiday: dict[str, Any]) -> str:
    return KIND_LABELS[holiday["rule"]["type"]]

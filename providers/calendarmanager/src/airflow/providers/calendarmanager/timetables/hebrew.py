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
The Hebrew calendar, calculated exactly: the fixed arithmetical rules, no observation and no dependency.

For holidays such as Rosh Hashanah, Yom Kippur, Sukkot, Passover and Shavuot. Month numbers follow the usual
convention: Nisan is 1 and Tishri is 7, and a Hebrew year starts at Tishri, in September or October. In a leap year
there are two Adars: month 12 is Adar (Adar I) and month 13 is Adar II, where Purim falls. Day numbers are proleptic
Gregorian ordinals (``datetime.date.toordinal``), so year 1 January 1 is day 1.

Hebrew year ``y + 3761`` starts in Gregorian year ``y`` (its first days are in autumn), so a rule's "year" is that
Gregorian year: ``date_in_rule_year(y, month, day)`` is the one day of Hebrew year ``y + 3761``.
"""

from __future__ import annotations

import datetime

HEBREW_EPOCH = -1373427  # the Gregorian ordinal of 1 Tishri of Hebrew year 1

NISAN, TISHRI = 1, 7
MONTH_NAMES = {
    1: "Nisan", 2: "Iyar", 3: "Sivan", 4: "Tammuz", 5: "Av", 6: "Elul", 7: "Tishri", 8: "Marheshvan",
    9: "Kislev", 10: "Tevet", 11: "Shevat", 12: "Adar (Adar I in a leap year)", 13: "Adar II (leap years only)",
}  # fmt: skip


def is_leap_year(year: int) -> bool:
    return (7 * year + 1) % 19 < 7


def last_month_of_year(year: int) -> int:
    return 13 if is_leap_year(year) else 12


def _elapsed_days(year: int) -> int:
    months = (235 * year - 234) // 19
    parts = 12084 + 13753 * months
    days = 29 * months + parts // 25920
    return days + 1 if (3 * (days + 1)) % 7 < 3 else days


def _new_year_delay(year: int) -> int:
    before, this, after = _elapsed_days(year - 1), _elapsed_days(year), _elapsed_days(year + 1)
    if after - this == 356:
        return 2
    if this - before == 382:
        return 1
    return 0


def new_year(year: int) -> int:
    """Return the day number of 1 Tishri of a Hebrew year."""
    return HEBREW_EPOCH + _elapsed_days(year) + _new_year_delay(year)


def days_in_year(year: int) -> int:
    return new_year(year + 1) - new_year(year)


def last_day_of_month(year: int, month: int) -> int:
    length = days_in_year(year)
    if month in (2, 4, 6, 10, 13) or (month == 12 and not is_leap_year(year)):
        return 29
    if month == 8 and length not in (355, 385):  # Marheshvan is long only in a "complete" year
        return 29
    if month == 9 and length in (353, 383):  # Kislev is short in a "deficient" year
        return 29
    return 30


def to_ordinal(year: int, month: int, day: int) -> int:
    """Return the day number of a Hebrew date."""
    total = new_year(year) + day - 1
    if month < TISHRI:
        total += sum(last_day_of_month(year, m) for m in range(TISHRI, last_month_of_year(year) + 1))
        total += sum(last_day_of_month(year, m) for m in range(NISAN, month))
    else:
        total += sum(last_day_of_month(year, m) for m in range(TISHRI, month))
    return total


def to_date(year: int, month: int, day: int) -> datetime.date:
    return datetime.date.fromordinal(to_ordinal(year, month, day))


def gregorian_dates(month: int, day: int, offset: int, year: int) -> list[datetime.date]:
    """Return the days in Gregorian `year` that fall on Hebrew month/day (plus `offset` days), 0 to 2 of them."""
    found = []
    for hebrew_year in (year + 3760, year + 3761):
        if month == 13 and not is_leap_year(hebrew_year):
            continue
        if day > last_day_of_month(hebrew_year, month):
            continue
        moved = to_date(hebrew_year, month, day) + datetime.timedelta(days=offset)
        if moved.year == year:
            found.append(moved)
    return found


def date_in_rule_year(year: int, month: int, day: int) -> datetime.date | None:
    """
    Return the day of Hebrew year ``year + 3761`` that falls on Hebrew month/day, or None.

    None when that year has no such day: Adar II in a year that is not a leap year, or the 30th of a 29-day month.
    """
    hebrew_year = year + 3761
    if month == 13 and not is_leap_year(hebrew_year):
        return None
    if day > last_day_of_month(hebrew_year, month):
        return None
    return to_date(hebrew_year, month, day)

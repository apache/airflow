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
Differential test: NamedScheduleTimetable, driven as the scheduler drives it (catchup=True), against an independent
implementation written here with zoneinfo only (its own Easter, holiday, business-day, week and clock-change rules).
Random timetables combine every option: rule types, picked days, weeks, months, counting from the end, business hours,
9 time zones (half-hour and 45-minute offsets, Lord Howe's 30-minute daylight saving), DST on or off, and random holiday
lists, from random starts between 1999 and 2098. Seeded, so a failure reproduces.
"""

from __future__ import annotations

import calendar
import datetime as dt
import random
from typing import Any
from zoneinfo import ZoneInfo

import pendulum
import pytest

from airflow.providers.calendarmanager.timetables import store
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable
from airflow.timetables.base import TimeRestriction

UTC = dt.UTC
ZONES = ["UTC", "America/Chicago", "Europe/London", "Australia/Sydney", "Asia/Kolkata", "Asia/Kathmandu",
         "Australia/Lord_Howe", "Pacific/Chatham", "America/St_Johns"]  # fmt: skip
WEEK_ZERO = dt.date(2025, 12, 22)
RUNS = 30


# -- independent rules ----------------------------------------------------------------------------------------------------
def western_easter(y):
    a, b, c = y % 19, y // 100, y % 100
    d, e, f = b // 4, b % 4, (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    l_ = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l_) // 451
    return dt.date(y, (h + l_ - 7 * m + 114) // 31, (h + l_ - 7 * m + 114) % 31 + 1)


def orthodox_easter(y):
    a, b, c = y % 4, y % 7, y % 19
    d = (19 * c + 15) % 30
    e = (2 * a + 4 * b - d + 34) % 7
    mo, da = divmod(d + e + 114, 31)
    return dt.date(y, mo, da + 1) + dt.timedelta(days=13 if y < 2100 else 14)


def observe(d, how):
    wd = d.weekday()
    if how == "none" or wd < 5:
        return d
    if how == "nearest_weekday":
        return d - dt.timedelta(days=1) if wd == 5 else d + dt.timedelta(days=1)
    if how == "next_weekday":
        return d + dt.timedelta(days=7 - wd)
    return d - dt.timedelta(days=wd - 4)


def holiday_on(h, y):
    r = h["rule"]
    if r["type"] == "date":
        d = dt.date.fromisoformat(r["date"])
        return d if d.year == y else None
    if not r.get("from_year", 0) <= y <= r.get("to_year", 9999):
        return None
    if r["type"] == "fixed":
        if (r["month"], r["day"]) == (2, 29) and not calendar.isleap(y):
            return None
        return observe(dt.date(y, r["month"], r["day"]), r["observance"])
    if r["type"] == "nth_weekday":
        days = [dt.date(y, r["month"], n) for n in range(1, calendar.monthrange(y, r["month"])[1] + 1)]
        matching = [d for d in days if d.weekday() == r["weekday"]]
        n = r["nth"]
        return matching[-1] if n == -1 else (matching[n - 1] if n <= len(matching) else None)
    base = orthodox_easter(y) if r["calendar"] == "orthodox" else western_easter(y)
    return base + dt.timedelta(days=r["offset"])


def holiday_set(holidays, year):
    out = set()
    for y in (year - 1, year, year + 1):
        for h in holidays:
            d = holiday_on(h, y)
            if d is not None and d.year == year:
                out.add(d)
    return out


_hcache: dict[Any, Any] = {}


def is_holiday(holidays, d):
    key = d.year
    if key not in _hcache:
        _hcache[key] = holiday_set(holidays, d.year)
    return d in _hcache[key]


def runs_on(defn, holidays, d):
    r, skip = defn["rule"], defn["skip_holidays"]
    t = r["type"]
    if t == "dates":
        ok = d.isoformat() in r["dates"]
    elif t == "weekly":
        ok = (
            d.weekday() in r["days"]
            and ((d - WEEK_ZERO).days // 7 - r["week_offset"]) % r["week_interval"] == 0
        )
    elif t == "monthly":
        if r["months"] and d.month not in r["months"]:
            return False
        last = calendar.monthrange(d.year, d.month)[1]
        ok = (last - d.day + 1 if r["from_end"] else d.day) in r["days"]
    else:
        if (r["months"] and d.month not in r["months"]) or d.weekday() >= 5:
            return False
        if skip and is_holiday(holidays, d):
            return False
        bdays = [x for x in (dt.date(d.year, d.month, n) for n in range(1, calendar.monthrange(d.year, d.month)[1] + 1))
                 if x.weekday() < 5 and not (skip and is_holiday(holidays, x))]  # fmt: skip
        num = len(bdays) - bdays.index(d) if r["from_end"] else bdays.index(d) + 1
        return num in r["index"]
    return ok and not (skip and is_holiday(holidays, d))


def standard_offset(zone):
    z = ZoneInfo(zone)
    return min(dt.datetime(2026, m, day, 12, tzinfo=z).utcoffset() for m in range(1, 13) for day in (1, 15))


def times_of(defn):
    bh = defn.get("business_hours")
    if not bh:
        return [dt.time(int(t[:2]), int(t[3:])) for t in defn["times"]]
    s = int(bh["start"][:2]) * 60 + int(bh["start"][3:])
    e = int(bh["end"][:2]) * 60 + int(bh["end"][3:])
    return [dt.time(m // 60, m % 60) for m in range(s, e + 1, bh["every_minutes"])]


def instant(day, t, zone, observe_dst):
    if not observe_dst:
        return dt.datetime.combine(day, t, tzinfo=dt.timezone(standard_offset(zone))).astimezone(UTC)
    z = ZoneInfo(zone)
    naive = dt.datetime.combine(day, t)
    first = naive.replace(tzinfo=z, fold=0)
    second = naive.replace(tzinfo=z, fold=1)
    exists = first.astimezone(UTC).astimezone(z).replace(tzinfo=None) == naive
    if (
        not exists
    ):  # in a spring-forward gap: the run is after the gap (the earlier offset applied to the wall time)
        return first.astimezone(UTC) if first.utcoffset() < second.utcoffset() else second.astimezone(UTC)
    return max(first.astimezone(UTC), second.astimezone(UTC))  # repeated time: once, at the second occurrence


def expected(defn, holidays, after, count, limit_days=366 * 8):
    zone, out = defn["timezone"], []
    local_zone = ZoneInfo(zone) if defn["observe_dst"] else dt.timezone(standard_offset(zone))
    day = after.astimezone(local_zone).date() - dt.timedelta(days=1)
    times = times_of(defn)
    if defn["rule"]["type"] == "dates":  # picked days are looked up directly: no search limit
        days = sorted(dt.date.fromisoformat(d) for d in defn["rule"]["dates"])
        candidates = [d for d in days if d >= day and runs_on(defn, holidays, d)]
    else:
        candidates = None
    anchor = day  # the search for the next run day gives up limit_days after the previous one (as the timetable does)
    while len(out) < count:
        if candidates is not None:
            if not candidates:
                break
            day = candidates.pop(0)
        elif (day - anchor).days > limit_days:
            break
        if candidates is not None or runs_on(defn, holidays, day):
            for inst in sorted({instant(day, t, zone, defn["observe_dst"]) for t in times}):
                if inst > after and len(out) < count:
                    out.append(inst)
                    anchor = day
        day += dt.timedelta(days=1)
    return out


# -- random definitions ------------------------------------------------------------------------------------------------
def random_holidays(rng):
    hs = []
    for i in range(rng.randint(0, 6)):
        kind = rng.choice(["fixed", "nth_weekday", "easter", "date"])
        if kind == "fixed":
            m = rng.randint(1, 12)
            rule = {"type": "fixed", "month": m, "day": rng.randint(1, calendar.monthrange(2024, m)[1]),
                    "observance": rng.choice(["none", "nearest_weekday", "next_weekday", "previous_weekday"])}  # fmt: skip
        elif kind == "nth_weekday":
            rule = {
                "type": "nth_weekday",
                "month": rng.randint(1, 12),
                "weekday": rng.randint(0, 6),
                "nth": rng.choice([1, 2, 3, 4, 5, -1]),
            }
        elif kind == "easter":
            rule = {
                "type": "easter",
                "offset": rng.randint(-50, 60),
                "calendar": rng.choice(["western", "orthodox"]),
            }
        else:
            rule = {
                "type": "date",
                "date": (dt.date(2000, 1, 1) + dt.timedelta(days=rng.randint(0, 36000))).isoformat(),
            }
        if kind != "date" and rng.random() < 0.2:
            a = rng.randint(2000, 2090)
            rule.update(from_year=a, to_year=a + rng.randint(0, 20))
        hs.append({"name": f"h{i}", "rule": rule})
    return hs


def random_definition(rng):
    kind = rng.choice(["weekly", "weekly", "monthly", "business", "dates"])
    if kind == "weekly":
        rule = {
            "type": "weekly",
            "days": sorted(rng.sample(range(7), rng.randint(1, 4))),
            "week_interval": rng.choice([1, 1, 2, 3, 4]),
            "week_offset": rng.randint(0, 3),
        }
    elif kind == "monthly":
        rule = {"type": "monthly", "days": sorted(rng.sample(range(1, 29), rng.randint(1, 3))), "from_end": rng.random() < 0.5,
                "months": sorted(rng.sample(range(1, 13), rng.randint(1, 4))) if rng.random() < 0.4 else []}  # fmt: skip
    elif kind == "business":
        rule = {"type": "business", "index": sorted(rng.sample(range(1, 21), rng.randint(1, 3))), "from_end": rng.random() < 0.5,
                "months": sorted(rng.sample(range(1, 13), rng.randint(1, 4))) if rng.random() < 0.4 else []}  # fmt: skip
    else:
        base = dt.date(rng.randint(2001, 2097), rng.randint(1, 12), 1)
        rule = {
            "type": "dates",
            "dates": sorted(
                {
                    (base + dt.timedelta(days=rng.randint(0, 700))).isoformat()
                    for _ in range(rng.randint(1, 30))
                }
            ),
        }
    zone = rng.choice(ZONES)
    defn = {
        "name": "fuzz",
        "timezone": zone,
        "observe_dst": rng.random() < 0.7,
        "rule": rule,
        "skip_holidays": rng.random() < 0.6,
    }
    if rng.random() < 0.25:
        start = rng.randint(0, 20 * 60)
        every = rng.choice([5, 7, 13, 25, 45, 60, 90])
        end = min(start + rng.randint(30, 6 * 60), 23 * 60 + 59)
        defn["times"], defn["business_hours"] = (
            [],
            {
                "start": f"{start // 60:02d}:{start % 60:02d}",
                "end": f"{end // 60:02d}:{end % 60:02d}",
                "every_minutes": every,
            },
        )
    else:
        picks = [
            rng.choice([0, 1, 2, 3, 23]) * 60 + rng.choice([0, 15, 30, 59])
            if rng.random() < 0.4
            else rng.randint(0, 1439)
            for _ in range(rng.randint(1, 4))
        ]
        defn["times"] = [f"{m // 60:02d}:{m % 60:02d}" for m in picks]
    return defn


def actual(tt, after, count):
    restriction = TimeRestriction(earliest=pendulum.instance(after), latest=None, catchup=True)
    last, out = None, []
    for _ in range(count):
        info = tt.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
        if info is None:
            break
        out.append(dt.datetime.fromtimestamp(info.data_interval.end.timestamp(), tz=UTC))
        last = info.data_interval
    return out


@pytest.fixture
def files_store(tmp_path, monkeypatch):
    monkeypatch.delenv("AIRFLOW__CALENDARMANAGER__STORE", raising=False)
    monkeypatch.setenv("AIRFLOW__CALENDARMANAGER__DATA_DIR", str(tmp_path))
    monkeypatch.setenv("AIRFLOW__CALENDARMANAGER__REFRESH_SECONDS", "0")
    store._cache.clear()
    store._text_cache.clear()


@pytest.mark.parametrize("seed", range(6))
def test_random_timetables_match_the_independent_implementation(files_store, seed):
    rng = random.Random(seed)
    for case in range(40):
        _hcache.clear()
        holidays = store.holiday_rules.validate_holidays(random_holidays(rng))
        store.save_holidays(holidays)
        defn = store.validate_definition(random_definition(rng))
        after = dt.datetime(
            rng.randint(1999, 2098),
            rng.randint(1, 12),
            rng.randint(1, 28),
            rng.randint(0, 23),
            rng.randint(0, 59),
            17,
            tzinfo=UTC,
        )
        got = actual(NamedScheduleTimetable("fuzz", definition=defn), after, RUNS)
        assert got == expected(defn, holidays, after, RUNS), (
            f"seed {seed} case {case}: {defn} {holidays} from {after}"
        )

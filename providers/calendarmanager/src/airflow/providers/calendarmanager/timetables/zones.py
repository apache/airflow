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
Time zones for schedules: any IANA zone, with a choice of whether to observe daylight saving time.

A schedule that observes DST runs at the same wall-clock time all year (08:00 is 08:00 in winter and in summer; the UTC
instant moves with the clock change). One that does not observe DST runs at the zone's *standard* time all year: a
fixed UTC offset, so the UTC instant never moves. Standard time is the zone's smallest UTC offset of the year, which is
the winter offset in the northern hemisphere and the same idea in the southern one.
"""

from __future__ import annotations

import datetime
import functools
from zoneinfo import ZoneInfo, available_timezones

import pendulum

REGIONS = (
    "Africa",
    "America",
    "Antarctica",
    "Arctic",
    "Asia",
    "Atlantic",
    "Australia",
    "Europe",
    "Indian",
    "Pacific",
)


@functools.lru_cache(maxsize=1)
def zone_names() -> tuple[str, ...]:
    """Return the zones offered in the UI."""
    names = {n for n in available_timezones() if n.split("/")[0] in REGIONS and "/" in n}
    return ("UTC", *sorted(names))


def is_valid_zone(name: object) -> bool:
    if not isinstance(name, str) or not name or len(name) > 64:
        return False
    try:
        pendulum.timezone(name)
        return True
    except Exception:  # InvalidTimezone; its module differs between pendulum versions
        return False


def _offsets(name: str, year: int) -> set[int]:
    zone = ZoneInfo(name)
    seen = set()
    for month in range(1, 13):
        for day in (1, 15):
            moment = datetime.datetime(year, month, day, 12, tzinfo=zone)
            offset = moment.utcoffset()
            if offset is not None:
                seen.add(int(offset.total_seconds()))
    return seen


def standard_offset(name: str, year: int | None = None) -> int:
    """Return the zone's standard-time UTC offset in seconds."""
    return min(_offsets(name, year or datetime.date.today().year))


def observes_dst(name: str, year: int | None = None) -> bool:
    return len(_offsets(name, year or datetime.date.today().year)) > 1


def format_offset(seconds: int) -> str:
    sign = "-" if seconds < 0 else "+"
    hours, rest = divmod(abs(seconds), 3600)
    return f"UTC{sign}{hours:02d}:{rest // 60:02d}"


def resolve_zone(name: str, observe_dst: bool = True, year: int | None = None):
    """
    Return the timezone a schedule runs in.

    The pendulum timezone a schedule runs in: the named zone, or (when not observing DST) its standard time as a fixed
    offset. A zone without DST is the same either way.
    """
    zone = pendulum.timezone(name)
    if observe_dst or not observes_dst(name, year):
        return zone
    return pendulum.fixed_timezone(standard_offset(name, year))


def describe_zone(name: str, observe_dst: bool = True) -> str:
    if not observes_dst(name):
        return f"{name} ({format_offset(standard_offset(name))}, no daylight saving time)"
    if observe_dst:
        return f"{name} (daylight saving time observed)"
    return f"{name} (standard time all year, {format_offset(standard_offset(name))})"


def zone_catalog(year: int | None = None) -> list[dict]:
    """For the UI dropdown: name, standard offset and whether the zone has daylight saving time."""
    year = year or datetime.date.today().year
    out = []
    for name in zone_names():
        offsets = _offsets(name, year)
        out.append({"name": name, "offset": format_offset(min(offsets)), "observes_dst": len(offsets) > 1})
    return out

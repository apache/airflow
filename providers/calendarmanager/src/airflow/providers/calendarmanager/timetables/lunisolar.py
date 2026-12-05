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
The East Asian lunisolar calendar and the 24 solar terms.

The East Asian lunisolar calendar and the 24 solar terms, for holidays such as Chinese New Year, the Mid-Autumn Festival,
Seollal, Chuseok, Tết, Qingming and Japan's equinox days. No dependency: new moons and the sun's longitude come from the
standard astronomical series (J. Meeus, Astronomical Algorithms), and the calendar rules are the modern ones:

* a month starts on the day (in the calendar's time zone) of a new moon;
* the 11th month contains the winter solstice; in a year with 13 months, the first month after the 11th month that
  contains no major solar term (sun at a multiple of 30 degrees) is the leap month, numbered like the month before it.

The time zone decides the day a new moon falls on, so the calendars can differ: China UTC+8, Korea UTC+9, Vietnam UTC+7
(Tết is sometimes a day before Chinese New Year, and in 1985 a month before). Checked against independent
implementations for 1901-2099 (tests/plugins/timetable_designer/test_lunisolar.py); rules are accepted for 1900-2100.

Limit: a new moon or solar term within a few minutes of midnight can be placed on either day by different methods. In
1901-2099 that affects one lunar month (the 9th month of 2057 starts at a new moon 2.4 seconds before midnight in Beijing
by this computation; published calendars start it the next day) and none of the solar-term holidays (Qingming, the
equinoxes).
"""

from __future__ import annotations

import datetime
import functools
import math

CALENDARS = {"chinese": 8, "korean": 9, "vietnamese": 7}  # UTC offset in hours of the modern calendars
# Earlier, Korea followed the Chinese calendar (UTC+8, until 1911) and Vietnam's was computed for UTC+8 (until 1967).
# China's calendar before 1929 followed older methods and differs in a few months (1916 New Year: 3 February, here 4th).
_EARLIER = {"chinese": (0, 8), "korean": (1912, 8), "vietnamese": (1968, 8)}


def zone_hours(calendar: str, year: int) -> float:
    """Return the UTC offset, in hours, the calendar uses in lunar year `year`."""
    since, earlier = _EARLIER[calendar]
    return CALENDARS[calendar] if year >= since else earlier


CALENDAR_LABELS = {"chinese": "Chinese", "korean": "Korean", "vietnamese": "Vietnamese"}
SOLAR_TERM_ZONES = {"chinese": 8, "korean": 9, "vietnamese": 7, "japanese": 9}
FIRST_YEAR, LAST_YEAR = 1900, 2100

# The 24 solar terms, from the spring equinox (sun at 0 degrees), every 15 degrees.
SOLAR_TERMS = [
    ("spring_equinox", "Spring Equinox (Chunfen)"), ("qingming", "Qingming (Clear and Bright)"),
    ("grain_rain", "Grain Rain (Guyu)"), ("start_of_summer", "Start of Summer (Lixia)"),
    ("grain_buds", "Grain Buds (Xiaoman)"), ("grain_in_ear", "Grain in Ear (Mangzhong)"),
    ("summer_solstice", "Summer Solstice (Xiazhi)"), ("minor_heat", "Minor Heat (Xiaoshu)"),
    ("major_heat", "Major Heat (Dashu)"), ("start_of_autumn", "Start of Autumn (Liqiu)"),
    ("end_of_heat", "End of Heat (Chushu)"), ("white_dew", "White Dew (Bailu)"),
    ("autumn_equinox", "Autumn Equinox (Qiufen)"), ("cold_dew", "Cold Dew (Hanlu)"),
    ("frost_descent", "Frost's Descent (Shuangjiang)"), ("start_of_winter", "Start of Winter (Lidong)"),
    ("minor_snow", "Minor Snow (Xiaoxue)"), ("major_snow", "Major Snow (Daxue)"),
    ("winter_solstice", "Winter Solstice (Dongzhi)"), ("minor_cold", "Minor Cold (Xiaohan)"),
    ("major_cold", "Major Cold (Dahan)"), ("start_of_spring", "Start of Spring (Lichun)"),
    ("rain_water", "Rain Water (Yushui)"), ("awakening_of_insects", "Awakening of Insects (Jingzhe)"),
]  # fmt: skip
SOLAR_TERM_LONGITUDE = {key: 15 * i for i, (key, _) in enumerate(SOLAR_TERMS)}
SOLAR_TERM_LABELS = dict(SOLAR_TERMS)
SYNODIC_MONTH = 29.530588853
_RAD = math.pi / 180


# -- dates and Julian day numbers ---------------------------------------------------------------------------------------


def _jdn(date: datetime.date) -> int:
    return date.toordinal() + 1721425


def _date(jdn: int) -> datetime.date:
    return datetime.date.fromordinal(jdn - 1721425)


def _delta_t_days(year: float) -> float:
    """TT - UT, in days (Espenak and Meeus polynomial fits; a few seconds of error do not move a day here)."""
    if year < 1920:
        t = year - 1900
        seconds = -2.79 + 1.494119 * t - 0.0598939 * t**2 + 0.0061966 * t**3 - 0.000197 * t**4
    elif year < 1941:
        t = year - 1920
        seconds = 21.20 + 0.84493 * t - 0.076100 * t**2 + 0.0020936 * t**3
    elif year < 1961:
        t = year - 1950
        seconds = 29.07 + 0.407 * t - t**2 / 233 + t**3 / 2547
    elif year < 1986:
        t = year - 1975
        seconds = 45.45 + 1.067 * t - t**2 / 260 - t**3 / 718
    elif year < 2005:
        t = year - 2000
        seconds = (
            63.86
            + 0.3345 * t
            - 0.060374 * t**2
            + 0.0017275 * t**3
            + 0.000651814 * t**4
            + 0.00002373599 * t**5
        )
    elif year < 2050:
        t = year - 2000
        seconds = 62.92 + 0.32217 * t + 0.005589 * t**2
    else:
        u = (year - 1820) / 100
        seconds = -20 + 32 * u**2 - 0.5628 * (2150 - year)
    return seconds / 86400


# -- the sun ------------------------------------------------------------------------------------------------------------


def _sun_longitude(jde: float) -> float:
    """Return the sun's apparent geocentric longitude in degrees at dynamical time `jde`."""
    t = (jde - 2451545.0) / 36525
    l0 = 280.46646 + 36000.76983 * t + 0.0003032 * t * t
    m = (357.52911 + 35999.05029 * t - 0.0001537 * t * t) * _RAD
    c = (
        (1.914602 - 0.004817 * t - 0.000014 * t * t) * math.sin(m)
        + (0.019993 - 0.000101 * t) * math.sin(2 * m)
        + 0.000289 * math.sin(3 * m)
    )
    omega = (125.04 - 1934.136 * t) * _RAD
    return (l0 + c - 0.00569 - 0.00478 * math.sin(omega)) % 360


def _sun_reaches(longitude: float, near_jd: float) -> float:
    """Return the dynamical time near `near_jd` when the sun reaches `longitude` degrees."""
    jd = near_jd
    for _ in range(50):
        delta = (longitude - _sun_longitude(jd) + 180) % 360 - 180
        jd += delta * 365.2422 / 360
        if abs(delta) < 1e-7:
            break
    return jd


@functools.lru_cache(maxsize=4096)
def solar_term_date(year: int, term: str, zone: str = "chinese") -> datetime.date:
    """Return the day the sun reaches a solar term in Gregorian `year`."""
    longitude = SOLAR_TERM_LONGITUDE[term]
    approx = (
        _jdn(datetime.date(year, 3, 20)) + ((longitude % 360) / 360) * 365.2422
    )  # spring equinox is near 20 March
    if approx > _jdn(datetime.date(year, 12, 31)):
        approx -= 365.2422  # the January terms (minor and major cold, ...)
    jde = _sun_reaches(longitude, approx)
    jd_ut = jde - _delta_t_days(year + 0.5)
    return _date(math.floor(jd_ut + 0.5 + SOLAR_TERM_ZONES[zone] / 24))


# -- the moon -----------------------------------------------------------------------------------------------------------


def _new_moon(k: int) -> float:
    """Return the dynamical time of the k-th new moon after 6 January 2000 (Meeus, chapter 49)."""
    t = k / 1236.85
    jde = 2451550.09766 + 29.530588861 * k + 0.00015437 * t**2 - 0.000000150 * t**3 + 0.00000000073 * t**4
    e = 1 - 0.002516 * t - 0.0000074 * t**2
    m = (2.5534 + 29.10535670 * k - 0.0000014 * t**2 - 0.00000011 * t**3) * _RAD
    mp = (201.5643 + 385.81693528 * k + 0.0107582 * t**2 + 0.00001238 * t**3 - 0.000000058 * t**4) * _RAD
    f = (160.7108 + 390.67050284 * k - 0.0016118 * t**2 - 0.00000227 * t**3 + 0.000000011 * t**4) * _RAD
    om = (124.7746 - 1.56375588 * k + 0.0020672 * t**2 + 0.00000215 * t**3) * _RAD
    jde += (
        -0.40720 * math.sin(mp) + 0.17241 * e * math.sin(m) + 0.01608 * math.sin(2 * mp) + 0.01039 * math.sin(2 * f)
        + 0.00739 * e * math.sin(mp - m) - 0.00514 * e * math.sin(mp + m) + 0.00208 * e * e * math.sin(2 * m)
        - 0.00111 * math.sin(mp - 2 * f) - 0.00057 * math.sin(mp + 2 * f) + 0.00056 * e * math.sin(2 * mp + m)
        - 0.00042 * math.sin(3 * mp) + 0.00042 * e * math.sin(m + 2 * f) + 0.00038 * e * math.sin(m - 2 * f)
        - 0.00024 * e * math.sin(2 * mp - m) - 0.00017 * math.sin(om) - 0.00007 * math.sin(mp + 2 * m)
        + 0.00004 * math.sin(2 * mp - 2 * f) + 0.00004 * math.sin(3 * m) + 0.00003 * math.sin(mp + m - 2 * f)
        + 0.00003 * math.sin(2 * mp + 2 * f) - 0.00003 * math.sin(mp + m + 2 * f) + 0.00003 * math.sin(mp - m + 2 * f)
        - 0.00002 * math.sin(mp - m - 2 * f) - 0.00002 * math.sin(3 * mp + m) + 0.00002 * math.sin(4 * mp)
    )  # fmt: skip
    arguments = [
        (0.000325, 299.77 + 0.107408 * k - 0.009173 * t**2), (0.000165, 251.88 + 0.016321 * k),
        (0.000164, 251.83 + 26.651886 * k), (0.000126, 349.42 + 36.412478 * k), (0.000110, 84.66 + 18.206239 * k),
        (0.000062, 141.74 + 53.303771 * k), (0.000060, 207.14 + 2.453732 * k), (0.000056, 154.84 + 7.306860 * k),
        (0.000047, 34.52 + 27.261239 * k), (0.000042, 207.19 + 0.121824 * k), (0.000040, 291.34 + 1.844379 * k),
        (0.000037, 161.72 + 24.198154 * k), (0.000035, 239.56 + 25.513099 * k), (0.000023, 331.55 + 3.592518 * k),
    ]  # fmt: skip
    return jde + sum(a * math.sin(arg * _RAD) for a, arg in arguments)


def _new_moon_day(k: int, zone_hours: float) -> int:
    """Return the Julian day number of the day of the k-th new moon."""
    jde = _new_moon(k)
    year = 2000 + k / 12.3685
    return math.floor(jde - _delta_t_days(year) + 0.5 + zone_hours / 24)


def _k_on_or_before(jdn: int, zone_hours: float) -> int:
    """Return the index of the last new moon on or before the day `jdn`."""
    k = math.floor((jdn - 2451550.09766) / SYNODIC_MONTH)
    while _new_moon_day(k + 1, zone_hours) <= jdn:
        k += 1
    while _new_moon_day(k, zone_hours) > jdn:
        k -= 1
    return k


def _major_term_index(jdn: int, zone_hours: float) -> int:
    """Which 30-degree sector the sun is in at the start (in the calendar's time zone) of the day `jdn`."""
    jd_ut = jdn - 0.5 - zone_hours / 24
    year = _date(jdn).year
    return int(_sun_longitude(jd_ut + _delta_t_days(year)) // 30)


def _has_major_term(k: int, zone_hours: float) -> bool:
    """Whether the lunar month starting with new moon k contains a major solar term (sun at a multiple of 30 degrees)."""
    return _major_term_index(_new_moon_day(k, zone_hours), zone_hours) != _major_term_index(
        _new_moon_day(k + 1, zone_hours), zone_hours
    )


@functools.lru_cache(maxsize=1024)
def _month_11(year: int, zone_hours: float) -> int:
    """Return the new moon index of the month containing the winter solstice of `year`."""
    solstice_jde = _sun_reaches(270, _jdn(datetime.date(year, 12, 21)))
    solstice_day = math.floor(solstice_jde - _delta_t_days(year + 0.97) + 0.5 + zone_hours / 24)
    return _k_on_or_before(solstice_day, zone_hours)


def _segment(year: int, zone_hours: float) -> list[tuple[int, bool, int]]:
    """
    Return the months between two winter-solstice months.

    The months from the 11th month (containing the winter solstice of Gregorian `year`) up to the next 11th month:
    (month number, is leap, new moon index). With 13 months in between, the first one after the 11th month that contains
    no major solar term is the leap month, numbered like the month before it.
    """
    start, end = _month_11(year, zone_hours), _month_11(year + 1, zone_hours)
    leap_k = (
        next((k for k in range(start + 1, end) if not _has_major_term(k, zone_hours)), None)
        if end - start == 13
        else None
    )
    months, number = [(11, False, start)], 11
    for k in range(start + 1, end):
        if k == leap_k:
            months.append((number, True, k))
        else:
            number = number % 12 + 1
            months.append((number, False, k))
    return months


@functools.lru_cache(maxsize=1024)
def _months_of_year(year: int, zone_hours: float) -> tuple[tuple[int, bool, int], ...]:
    """Return the months of lunar year `year`, 1st to 12th, leap month included."""
    months = _segment(year - 1, zone_hours) + _segment(year, zone_hours)
    firsts = [i for i, (number, leap, _) in enumerate(months) if number == 1 and not leap]
    return tuple(months[firsts[0] : firsts[1]])


@functools.lru_cache(maxsize=8192)
def lunar_to_gregorian(year: int, month: int, day: int, calendar: str = "chinese") -> datetime.date | None:
    """
    Return the Gregorian date of a lunar date, or None.

    The Gregorian date of day `day` of (non-leap) month `month` of lunar year `year`, or None when that month has fewer
    days (a lunar month has 29 or 30). Lunar year `year` is the one whose New Year falls in Gregorian `year`.
    """
    zone = zone_hours(calendar, year)
    for number, leap, k in _months_of_year(year, zone):
        if number == month and not leap:
            start, next_start = _new_moon_day(k, zone), _new_moon_day(k + 1, zone)
            return _date(start + day - 1) if day <= next_start - start else None
    return None  # pragma: no cover - every year has months 1 to 12


def lunar_new_year(year: int, calendar: str = "chinese") -> datetime.date:
    day = lunar_to_gregorian(year, 1, 1, calendar)
    if day is None:  # pragma: no cover - every lunar year has a first month
        raise ValueError(f"No lunar new year found for {year}.")
    return day

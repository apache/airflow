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
"""Time zones: any zone, and whether daylight saving time is observed."""

from __future__ import annotations

import pendulum
import pytest

from airflow.providers.calendarmanager.timetables import zones

NOW_YEAR = 2026


def test_the_dropdown_offers_utc_and_the_region_zones_without_legacy_aliases():
    names = zones.zone_names()
    assert names[0] == "UTC"
    for expected in (
        "America/Chicago",
        "Europe/Berlin",
        "Asia/Kolkata",
        "Australia/Sydney",
        "Pacific/Auckland",
        "Africa/Cairo",
    ):
        assert expected in names
    for legacy in ("US/Central", "Etc/GMT+6", "posix/UTC", "EST5EDT"):
        assert legacy not in names
    assert list(names[1:]) == sorted(names[1:])
    assert len(names) > 300


@pytest.mark.parametrize(
    ("name", "valid"),
    [
        ("Europe/Berlin", True),
        ("UTC", True),
        ("US/Central", True),
        ("Mars/Base", False),
        ("", False),
        (None, False),
        (5, False),
        ("x" * 80, False),
    ],
)
def test_zone_validity(name, valid):
    assert zones.is_valid_zone(name) is valid


@pytest.mark.parametrize(
    ("name", "offset", "dst"),
    [
        ("America/Chicago", -6 * 3600, True),
        ("America/Phoenix", -7 * 3600, False),  # a US zone without daylight saving time
        ("Europe/Berlin", 3600, True),
        ("Europe/London", 0, True),
        ("Europe/Dublin", 0, True),  # its winter time is the smallest offset: the standard time
        ("Asia/Kolkata", 19800, False),  # a half-hour offset
        ("Asia/Kathmandu", 20700, False),  # a 45-minute offset
        ("Australia/Sydney", 10 * 3600, True),  # southern hemisphere: DST in December
        ("Pacific/Auckland", 12 * 3600, True),
        ("America/Sao_Paulo", -3 * 3600, False),  # abolished DST in 2019
        ("UTC", 0, False),
    ],
)
def test_standard_offset_and_whether_a_zone_observes_dst(name, offset, dst):
    assert zones.standard_offset(name, NOW_YEAR) == offset
    assert zones.observes_dst(name, NOW_YEAR) is dst


@pytest.mark.parametrize(
    ("seconds", "text"),
    [
        (-21600, "UTC-06:00"),
        (19800, "UTC+05:30"),
        (0, "UTC+00:00"),
        (20700, "UTC+05:45"),
        (-12600, "UTC-03:30"),
    ],
)
def test_offsets_are_written_like_people_read_them(seconds, text):
    assert zones.format_offset(seconds) == text


def test_observing_dst_gives_the_named_zone_and_not_observing_gives_a_fixed_standard_offset():
    named = zones.resolve_zone("America/Chicago", True, NOW_YEAR)
    fixed = zones.resolve_zone("America/Chicago", False, NOW_YEAR)
    summer, winter = pendulum.datetime(2026, 7, 1, 8, tz=named), pendulum.datetime(2026, 1, 1, 8, tz=named)
    assert (summer.offset, winter.offset) == (-5 * 3600, -6 * 3600)
    assert (
        pendulum.datetime(2026, 7, 1, 8, tz=fixed).offset
        == pendulum.datetime(2026, 1, 1, 8, tz=fixed).offset
        == -6 * 3600
    )


def test_a_zone_without_dst_is_the_same_whether_or_not_dst_is_observed():
    for flag in (True, False):
        moment = pendulum.datetime(2026, 7, 1, 8, tz=zones.resolve_zone("Asia/Kolkata", flag, NOW_YEAR))
        assert moment.offset == 19800


def test_zones_are_described_in_words():
    assert zones.describe_zone("America/Chicago", True) == "America/Chicago (daylight saving time observed)"
    assert (
        zones.describe_zone("America/Chicago", False) == "America/Chicago (standard time all year, UTC-06:00)"
    )
    assert zones.describe_zone("Asia/Kolkata", True) == "Asia/Kolkata (UTC+05:30, no daylight saving time)"


def test_the_catalog_for_the_dropdown_says_which_zones_observe_dst():
    catalog = {z["name"]: z for z in zones.zone_catalog(NOW_YEAR)}
    assert catalog["America/Chicago"] == {
        "name": "America/Chicago",
        "offset": "UTC-06:00",
        "observes_dst": True,
    }
    assert catalog["Asia/Kolkata"]["observes_dst"] is False
    assert catalog["UTC"]["offset"] == "UTC+00:00"
    assert len(catalog) == len(zones.zone_names())

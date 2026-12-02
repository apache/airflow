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
from __future__ import annotations

import pendulum

from airflow.sdk.definitions.timetables.events import EventsTimetable


def test_events_timetable_defaults():
    d1 = pendulum.datetime(2026, 12, 24, tz="UTC")
    timetable = EventsTimetable(event_dates=[d1])

    assert timetable.event_dates == [d1]
    assert timetable.restrict_to_events is False
    assert timetable.description is None


def test_events_timetable_custom_options():
    d1 = pendulum.datetime(2026, 12, 24, tz="UTC")
    timetable = EventsTimetable(
        event_dates=[d1],
        restrict_to_events=True,
        description="Holiday schedule",
    )

    assert timetable.event_dates == [d1]
    assert timetable.restrict_to_events is True
    assert timetable.description == "Holiday schedule"


def test_events_timetable_empty_event_dates():
    timetable = EventsTimetable(event_dates=[])

    assert timetable.event_dates == []


def test_events_timetable_accepts_iterable():
    dates = (pendulum.datetime(2026, 12, day, tz="UTC") for day in (24, 25))
    timetable = EventsTimetable(event_dates=dates, presorted=True)

    assert isinstance(timetable.event_dates, list)
    assert timetable.event_dates == [
        pendulum.datetime(2026, 12, 24, tz="UTC"),
        pendulum.datetime(2026, 12, 25, tz="UTC"),
    ]

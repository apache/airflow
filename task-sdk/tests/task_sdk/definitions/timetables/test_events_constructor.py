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


def test_events_timetable_uses_default_options():
    event_dates = [pendulum.datetime(2026, 12, 24, tz="UTC")]

    timetable = EventsTimetable(event_dates=event_dates)

    assert timetable.event_dates == event_dates
    assert timetable.restrict_to_events is False
    assert timetable.description is None


def test_events_timetable_accepts_custom_options():
    event_dates = [pendulum.datetime(2026, 12, 24, tz="UTC")]

    timetable = EventsTimetable(
        event_dates=event_dates,
        restrict_to_events=True,
        description="Holiday schedule",
    )

    assert timetable.restrict_to_events is True
    assert timetable.description == "Holiday schedule"


def test_events_timetable_accepts_empty_event_dates():
    timetable = EventsTimetable(event_dates=[])

    assert timetable.event_dates == []


def test_events_timetable_materializes_generator_event_dates():
    event_dates = [
        pendulum.datetime(2026, 12, 24, tz="UTC"),
        pendulum.datetime(2026, 12, 31, tz="UTC"),
    ]

    timetable = EventsTimetable(event_dates=(event_date for event_date in event_dates))

    assert timetable.event_dates == event_dates

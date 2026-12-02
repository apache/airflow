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


def test_events_timetable_sorts_unsorted_dates_by_default():
    d1 = pendulum.datetime(2026, 12, 31, tz="UTC")
    d2 = pendulum.datetime(2026, 12, 24, tz="UTC")
    d3 = pendulum.datetime(2026, 12, 28, tz="UTC")

    timetable = EventsTimetable(event_dates=[d1, d2, d3])

    assert timetable.event_dates == [d2, d3, d1]


def test_events_timetable_presorted_true_preserves_order():
    d1 = pendulum.datetime(2026, 12, 31, tz="UTC")
    d2 = pendulum.datetime(2026, 12, 24, tz="UTC")

    timetable = EventsTimetable(event_dates=[d1, d2], presorted=True)

    assert timetable.event_dates == [d1, d2]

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
import pytest

from airflow.sdk.definitions.timetables.events import EventsTimetable

DEC_24 = pendulum.datetime(2026, 12, 24, tz="UTC")
DEC_28 = pendulum.datetime(2026, 12, 28, tz="UTC")
DEC_31 = pendulum.datetime(2026, 12, 31, tz="UTC")


@pytest.mark.parametrize(
    ("event_dates", "presorted", "expected"),
    [
        pytest.param([DEC_31, DEC_24, DEC_28], False, [DEC_24, DEC_28, DEC_31], id="unsorted-list"),
        pytest.param((d for d in [DEC_31, DEC_24]), False, [DEC_24, DEC_31], id="unsorted-generator"),
        pytest.param([DEC_31, DEC_24], True, [DEC_31, DEC_24], id="presorted-kept-as-given"),
    ],
)
def test_events_timetable_orders_event_dates(event_dates, presorted, expected):
    timetable = EventsTimetable(event_dates=event_dates, presorted=presorted)

    assert timetable.event_dates == expected

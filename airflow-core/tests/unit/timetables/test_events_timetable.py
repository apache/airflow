#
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
import time_machine

from airflow._shared.timezones.timezone import utc
from airflow.sdk import EventsTimetable as SdkEventsTimetable
from airflow.serialization.decoders import decode_timetable
from airflow.serialization.encoders import encode_timetable
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable
from airflow.timetables.events import EventsTimetable

BEFORE_DATE = pendulum.DateTime(2021, 9, 4, tzinfo=utc)  # Precedes all events
START_DATE = pendulum.DateTime(2021, 9, 7, tzinfo=utc)

EVENT_DATES = [
    pendulum.DateTime(2021, 9, 6, tzinfo=utc),
    pendulum.DateTime(2021, 9, 7, tzinfo=utc),
    pendulum.DateTime(2021, 9, 8, tzinfo=utc),
    pendulum.DateTime(2021, 9, 8, tzinfo=utc),  # deliberate duplicate, should be ignored
    pendulum.DateTime(2021, 10, 9, tzinfo=utc),  # deliberately out of order
    pendulum.DateTime(2021, 9, 10, tzinfo=utc),
]

EVENT_DATES_SORTED = [
    pendulum.DateTime(2021, 9, 6, tzinfo=utc),
    pendulum.DateTime(2021, 9, 7, tzinfo=utc),
    pendulum.DateTime(2021, 9, 8, tzinfo=utc),
    pendulum.DateTime(2021, 9, 10, tzinfo=utc),
    pendulum.DateTime(2021, 10, 9, tzinfo=utc),
]

NON_EVENT_DATE = pendulum.DateTime(2021, 10, 1, tzinfo=utc)
MOST_RECENT_EVENT = pendulum.DateTime(2021, 9, 10, tzinfo=utc)


@pytest.fixture
def restriction():
    return TimeRestriction(earliest=START_DATE, latest=None, catchup=True)


@pytest.fixture
def unrestricted_timetable():
    return EventsTimetable(event_dates=EVENT_DATES)


@pytest.fixture
def restricted_timetable():
    return EventsTimetable(event_dates=EVENT_DATES, restrict_to_events=True)


@pytest.fixture
def indexed_timetable():
    class IndexedDates(list):
        def __iter__(self):
            pytest.fail("Scanned the event list")

        def __getitem__(self, index):
            if isinstance(index, slice):
                pytest.fail("Copied the event list")
            return super().__getitem__(index)

    timetable = EventsTimetable(EVENT_DATES, restrict_to_events=True)
    timetable.event_dates = IndexedDates(timetable.event_dates)
    return timetable


@pytest.mark.parametrize(
    ("earliest", "previous", "expected"),
    [
        (None, None, EVENT_DATES[0]),
        (MOST_RECENT_EVENT, None, MOST_RECENT_EVENT),
        (START_DATE, DataInterval.exact(EVENT_DATES[2]), MOST_RECENT_EVENT),
    ],
)
def test_next_event_without_scanning_dates(indexed_timetable, earliest, previous, expected):
    assert indexed_timetable.next_dagrun_info(
        last_automated_data_interval=previous,
        restriction=TimeRestriction(earliest=earliest, latest=None, catchup=True),
    ) == DagRunInfo.exact(expected)


def test_manual_event_without_copying_dates(indexed_timetable):
    assert indexed_timetable.infer_manual_data_interval(run_after=MOST_RECENT_EVENT) == DataInterval.exact(
        MOST_RECENT_EVENT
    )


@pytest.mark.parametrize(
    ("start", "end"),
    list(zip(EVENT_DATES, EVENT_DATES)),
)
def test_dag_run_info_interval(start: pendulum.DateTime, end: pendulum.DateTime):
    expected_info = DagRunInfo(
        run_after=end, data_interval=DataInterval(start, end), partition_date=None, partition_key=None
    )
    assert DagRunInfo.interval(start, end) == expected_info


def test_manual_with_unrestricted(unrestricted_timetable: Timetable, restriction: TimeRestriction):
    """When not using strict event dates, manual runs have run_after as the data interval"""
    manual_run_data_interval = unrestricted_timetable.infer_manual_data_interval(run_after=NON_EVENT_DATE)
    expected_data_interval = DataInterval.exact(NON_EVENT_DATE)
    assert expected_data_interval == manual_run_data_interval


def test_manual_with_restricted_middle(restricted_timetable: Timetable, restriction: TimeRestriction):
    """
    Test that when using strict event dates, manual runs after the first event have the
    most recent event's date as the start interval
    """
    manual_run_data_interval = restricted_timetable.infer_manual_data_interval(run_after=NON_EVENT_DATE)
    expected_data_interval = DataInterval.exact(MOST_RECENT_EVENT)
    assert expected_data_interval == manual_run_data_interval


def test_manual_with_restricted_before(restricted_timetable: Timetable, restriction: TimeRestriction):
    """
    Test that when using strict event dates, manual runs before the first event have the first event's date
    as the start interval
    """
    manual_run_data_interval = restricted_timetable.infer_manual_data_interval(run_after=BEFORE_DATE)
    expected_data_interval = DataInterval.exact(EVENT_DATES[0])
    assert expected_data_interval == manual_run_data_interval


@pytest.mark.parametrize(
    ("last_automated_data_interval", "expected_next_info"),
    [
        pytest.param(None, DagRunInfo.interval(START_DATE, START_DATE)),
        pytest.param(
            DataInterval(EVENT_DATES_SORTED[0], EVENT_DATES_SORTED[0]),
            DagRunInfo.interval(START_DATE, START_DATE),
        ),
    ]
    + [
        pytest.param(DataInterval(day1, day1), DagRunInfo.interval(day2, day2))
        for day1, day2 in zip(EVENT_DATES_SORTED[1:], EVENT_DATES_SORTED[2:])
    ]
    + [pytest.param(DataInterval(EVENT_DATES_SORTED[-1], EVENT_DATES_SORTED[-1]), None)],
)
def test_subsequent_weekday_schedule(
    unrestricted_timetable: Timetable,
    restriction: TimeRestriction,
    last_automated_data_interval: DataInterval,
    expected_next_info: DagRunInfo,
):
    """The next four subsequent runs cover the next four weekdays each."""
    next_info = unrestricted_timetable.next_dagrun_info(
        last_automated_data_interval=last_automated_data_interval,
        restriction=restriction,
    )
    assert next_info == expected_next_info


@pytest.mark.parametrize(
    "current_date",
    [
        pytest.param(pendulum.DateTime(2021, 9, 1, tzinfo=utc), id="when-current-date-is-before-first-event"),
        pytest.param(pendulum.DateTime(2021, 9, 8, tzinfo=utc), id="when-current-date-is-in-the-middle"),
        pytest.param(pendulum.DateTime(2021, 12, 9, tzinfo=utc), id="when-current-date-is-after-last-event"),
    ],
)
@pytest.mark.parametrize(
    "last_automated_data_interval",
    [
        pytest.param(None, id="first-run"),
        pytest.param(DataInterval(start=BEFORE_DATE, end=BEFORE_DATE), id="subsequent-run"),
    ],
)
def test_no_catchup_first_starts(
    last_automated_data_interval: DataInterval | None,
    current_date,
    unrestricted_timetable: Timetable,
) -> None:
    # we don't use the last_automated_data_interval here because it's always less than the first event
    expected_date = max(current_date, START_DATE, EVENT_DATES_SORTED[0])
    expected_info = None
    if expected_date <= EVENT_DATES_SORTED[-1]:
        expected_info = DagRunInfo.interval(start=expected_date, end=expected_date)

    with time_machine.travel(current_date):
        next_info = unrestricted_timetable.next_dagrun_info(
            last_automated_data_interval=last_automated_data_interval,
            restriction=TimeRestriction(earliest=START_DATE, latest=None, catchup=False),
        )
    assert next_info == expected_info


def test_empty_timetable() -> None:
    empty_timetable = EventsTimetable(event_dates=[])
    next_info = empty_timetable.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=START_DATE, latest=None, catchup=False),
    )
    assert next_info is None


def test_empty_timetable_manual_run() -> None:
    empty_timetable = EventsTimetable(event_dates=[])
    manual_run_data_interval = empty_timetable.infer_manual_data_interval(run_after=START_DATE)
    assert manual_run_data_interval == DataInterval(start=START_DATE, end=START_DATE)


def test_serialize(unrestricted_timetable: Timetable):
    serialized = unrestricted_timetable.serialize()
    assert serialized == {
        "event_dates": [
            "2021-09-06T00:00:00+00:00",
            "2021-09-07T00:00:00+00:00",
            "2021-09-08T00:00:00+00:00",
            "2021-09-08T00:00:00+00:00",
            "2021-09-10T00:00:00+00:00",
            "2021-10-09T00:00:00+00:00",
        ],
        "restrict_to_events": False,
        "_summary": "6 events",
        "description": "6 events between 2021-09-06T00:00:00+00:00 and 2021-10-09T00:00:00+00:00",
    }


def test_deserialized_events_are_scheduled_in_chronological_order():
    timetable = EventsTimetable.deserialize(
        {
            "event_dates": ["2025-11-02T01:15:00-05:00", "2025-11-02T01:45:00-04:00"],
            "restrict_to_events": False,
            "description": None,
        }
    )
    restriction = TimeRestriction(earliest=None, latest=None, catchup=True)
    first = timetable.next_dagrun_info(last_automated_data_interval=None, restriction=restriction)
    assert first == DagRunInfo.exact(pendulum.datetime(2025, 11, 2, 5, 45))
    assert timetable.next_dagrun_info(
        last_automated_data_interval=first.data_interval, restriction=restriction
    ) == DagRunInfo.exact(pendulum.datetime(2025, 11, 2, 6, 15))


def test_timetable_after_serialization_is_the_same():
    description = "Example description"
    dates = sorted(EVENT_DATES)
    timetable = EventsTimetable(
        event_dates=dates, restrict_to_events=True, description=description, presorted=True
    )
    assert timetable.summary == description
    assert timetable.description == description
    assert timetable.event_dates == dates

    deserialized: EventsTimetable = timetable.deserialize(timetable.serialize())
    assert deserialized.summary == description
    assert deserialized.description == description
    assert deserialized.event_dates == dates


def test_timetable_without_description_after_serialization_is_the_same():
    dates = sorted(EVENT_DATES)
    timetable = EventsTimetable(event_dates=dates, presorted=True)
    summary = timetable.summary
    description = timetable.description
    assert timetable.event_dates == dates

    deserialized: EventsTimetable = timetable.deserialize(timetable.serialize())
    assert deserialized.summary == summary
    assert deserialized.description == description
    assert deserialized.event_dates == dates


@pytest.mark.parametrize(
    ("kwargs", "expected_summary", "expected_description"),
    [
        pytest.param(
            {},
            "5 events",
            "5 events between 2021-09-06T00:00:00+00:00 and 2021-10-09T00:00:00+00:00",
            id="no-description",
        ),
        pytest.param({"description": "World Cup"}, "World Cup", "World Cup", id="description"),
        pytest.param(
            {"restrict_to_events": True},
            "5 events",
            "5 events between 2021-09-06T00:00:00+00:00 and 2021-10-09T00:00:00+00:00",
            id="restrict-to-events",
        ),
        pytest.param({"event_dates": []}, "0 events", "No events", id="empty"),
    ],
)
def test_sdk_timetable_decodes_to_core_timetable(kwargs, expected_summary, expected_description):
    sdk_timetable = SdkEventsTimetable(**{"event_dates": EVENT_DATES_SORTED, **kwargs})
    timetable = decode_timetable(encode_timetable(sdk_timetable))
    assert isinstance(timetable, EventsTimetable)
    assert timetable.summary == expected_summary
    assert timetable.description == expected_description
    assert timetable.event_dates == sdk_timetable.event_dates
    assert timetable.restrict_to_events == sdk_timetable.restrict_to_events

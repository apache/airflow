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
"""The original timetables (weekday, days of a period, n-th business day): parameters, holidays, serialization."""

from __future__ import annotations

import datetime
import json
import os

import pendulum
import pytest
from pendulum import Time

from airflow.providers.calendarmanager.timetables import (
    BusinessDayTimetable,
    ValidDayTimetable,
    WeekDayTimetable,
)
from airflow.providers.calendarmanager.timetables.holidays import MissingHolidaysError

from unit.calendarmanager.conftest import ct, run_catchup

D = datetime.date
CHICAGO = "America/Chicago"


def local_dates(tt, start, n):
    return [i.end.in_timezone(tt._timezone).date() for i in run_catchup(tt, start, n)]


def _write(path, doc):
    path.write_text(json.dumps(doc))
    st = os.stat(path)
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))  # a fresh mtime on coarse filesystems


@pytest.mark.parametrize(
    "make",
    [
        lambda f: WeekDayTimetable(
            dag_id="test_dag",
            days_of_the_week=[0, 3],
            times=[Time(10, 0), Time(20, 0)],
            holidays_filepath=f,
            check_holiday=True,
            timezone=CHICAGO,
        ),
        lambda f: ValidDayTimetable(
            dag_id="test_dag",
            valid_indices=[1, 10, 40],
            time=Time(10, 0),
            period="quarter",
            holidays_filepath=f,
            timezone=CHICAGO,
        ),
        lambda f: BusinessDayTimetable(
            dag_id="test_dag",
            business_days_index=[3],
            hour=19,
            minute=30,
            holidays_filepath=f,
            check_holiday=True,
            timezone=CHICAGO,
        ),
        lambda f: WeekDayTimetable(
            dag_id="x",
            days_of_the_week=[0],
            times=[Time(8, 0)],
            week_interval=3,
            week_offset=1,
            timezone="Asia/Kolkata",
        ),
        lambda f: ValidDayTimetable(
            dag_id="x",
            valid_indices=[1],
            time=Time(8, 0),
            months=[2, 5],
            from_end=True,
            timezone="Europe/Berlin",
            observe_dst=False,
        ),
        lambda f: BusinessDayTimetable(
            dag_id="x",
            business_days_index=[2],
            months=[3],
            from_end=True,
            hour=8,
            timezone="Australia/Sydney",
        ),
    ],
    ids=["weekday", "validday", "businessday", "weekday-params", "validday-params", "businessday-params"],
)
def test_serialization_round_trip_gives_the_same_runs(make, holidays_file):
    original = make(holidays_file)
    restored = type(original).deserialize(json.loads(json.dumps(original.serialize())))
    assert restored.serialize() == original.serialize()
    a, b = run_catchup(original, ct(2026, 1, 1), 12), run_catchup(restored, ct(2026, 1, 1), 12)
    assert [x.end.timestamp() for x in a] == [x.end.timestamp() for x in b]


def test_every_other_week(holidays_file):
    tt = WeekDayTimetable(
        dag_id="test_dag",
        days_of_the_week=[pendulum.FRIDAY],
        times=[Time(17, 0)],
        week_interval=2,
        timezone=CHICAGO,
    )
    assert local_dates(tt, ct(2026, 1, 1), 3) == [
        D(2026, 1, 9),
        D(2026, 1, 23),
        D(2026, 2, 6),
    ]  # even ISO weeks


def test_days_of_the_month_limited_to_months_and_counted_from_the_end():
    quarterly = ValidDayTimetable(
        dag_id="x", valid_indices=[15], time=Time(9, 0), months=[1, 4, 7, 10], timezone=CHICAGO
    )
    assert local_dates(quarterly, ct(2026, 1, 1), 5) == [
        D(2026, 1, 15),
        D(2026, 4, 15),
        D(2026, 7, 15),
        D(2026, 10, 15),
        D(2027, 1, 15),
    ]
    last_two = ValidDayTimetable(
        dag_id="x", valid_indices=[1, 2], time=Time(9, 0), from_end=True, timezone=CHICAGO
    )
    assert local_dates(last_two, ct(2026, 1, 1), 5) == [
        D(2026, 1, 30),
        D(2026, 1, 31),
        D(2026, 2, 27),
        D(2026, 2, 28),
        D(2026, 3, 30),
    ]


def test_business_days_from_the_end_and_in_chosen_months():
    last = BusinessDayTimetable(dag_id="x", business_days_index=[1], hour=18, from_end=True, timezone=CHICAGO)
    assert local_dates(last, ct(2026, 1, 1), 3) == [D(2026, 1, 30), D(2026, 2, 27), D(2026, 3, 31)]
    first_of_quarter = BusinessDayTimetable(
        dag_id="x", business_days_index=[1], hour=18, months=[1, 4, 7, 10], timezone=CHICAGO
    )
    assert local_dates(first_of_quarter, ct(2025, 12, 31), 3) == [D(2026, 1, 1), D(2026, 4, 1), D(2026, 7, 1)]


def test_holidays_are_off_by_default_so_no_holidays_file_entry_is_needed(holidays_file):
    for tt in (
        WeekDayTimetable(
            dag_id="not_listed", days_of_the_week=[0], times=[Time(8, 0)], holidays_filepath=holidays_file
        ),
        BusinessDayTimetable(
            dag_id="not_listed", business_days_index=[1], hour=8, holidays_filepath=holidays_file
        ),
    ):
        assert tt.serialize()["check_holiday"] is False


def test_holidays_for_a_dag_id_are_skipped_when_switched_on(holidays_file):
    # conftest's holidays file lists 2026-11-02 (a Monday) for test_dag
    on = WeekDayTimetable(
        dag_id="test_dag",
        days_of_the_week=[0],
        times=[Time(8, 0)],
        holidays_filepath=holidays_file,
        check_holiday=True,
        timezone=CHICAGO,
    )
    off = WeekDayTimetable(
        dag_id="test_dag",
        days_of_the_week=[0],
        times=[Time(8, 0)],
        holidays_filepath=holidays_file,
        timezone=CHICAGO,
    )
    assert D(2026, 11, 2) not in local_dates(on, ct(2026, 10, 25), 3)
    assert D(2026, 11, 2) in local_dates(off, ct(2026, 10, 25), 3)


def test_switching_holidays_on_for_a_dag_id_without_an_entry_is_an_error(holidays_file):
    with pytest.raises(MissingHolidaysError, match="no entry"):
        BusinessDayTimetable(
            dag_id="not_listed",
            business_days_index=[1],
            hour=8,
            holidays_filepath=holidays_file,
            check_holiday=True,
        )


def test_a_changed_holidays_file_is_reloaded(tmp_path):
    path = tmp_path / "holidays.json"
    _write(path, {"d": {"2026": ["2026-11-02"]}})
    tt = BusinessDayTimetable(
        dag_id="d", business_days_index=[1], hour=8, holidays_filepath=str(path), check_holiday=True
    )
    assert D(2026, 11, 2) in tt.holidays[2026]
    _write(path, {"d": {"2026": ["2026-11-03"]}})
    assert tt.holidays[2026] == {D(2026, 11, 3)}


def test_the_original_arithmetic_is_still_reachable():
    kwargs = dict(dag_id="x", days_of_the_week=[0], times=[Time(8, 0)], timezone=CHICAGO)
    assert WeekDayTimetable(**kwargs).serialize()["dst_safe"] is True
    assert WeekDayTimetable(dst_safe=False, **kwargs).serialize()["dst_safe"] is False


@pytest.mark.parametrize(
    "index", [24, 31]
)  # inside the original 1-31 range, but beyond any month's business days
def test_a_business_day_no_month_reaches_is_refused_at_once(index):
    with pytest.raises(ValueError, match="never match"):
        BusinessDayTimetable(dag_id="x", business_days_index=[index], hour=8)
    BusinessDayTimetable(dag_id="x", business_days_index=[23], hour=8)


def test_a_day_the_chosen_months_never_have_is_refused_at_once():
    with pytest.raises(ValueError, match="never occur"):
        ValidDayTimetable(dag_id="x", valid_indices=[31], time=Time(8, 0), months=[4, 6, 9, 11])
    with pytest.raises(ValueError, match="never occur"):
        ValidDayTimetable(dag_id="x", valid_indices=[30], time=Time(8, 0), months=[2])
    ValidDayTimetable(dag_id="x", valid_indices=[29], time=Time(8, 0), months=[2])  # leap years


def test_the_weekday_summary_names_the_days_it_runs_on():
    """The summary Airflow shows for the Dag: Monday-Friday, not Sun-Thu (pendulum 3 numbers Monday 0)."""
    from pendulum import Time

    tt = WeekDayTimetable(
        dag_id="x", days_of_the_week=[0, 1, 2, 3, 4], times=[Time(8, 0)], timezone="America/Chicago"
    )
    assert tt.summary == "Weekdays [Mon, Tue, Wed, Thu, Fri] at [8:00]"
    assert (
        WeekDayTimetable(dag_id="x", days_of_the_week=[6], times=[Time(9, 30)]).summary
        == "Weekdays [Sun] at [9:30]"
    )

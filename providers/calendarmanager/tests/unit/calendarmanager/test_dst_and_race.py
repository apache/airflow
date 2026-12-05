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
DST and scheduler/Dag-processor race behaviour of the shared timetable base, exercised through each timetable.

Central time switches: 2026-03-08 02:00 CST -> 03:00 CDT (02:xx does not exist) and
2026-11-01 02:00 CDT -> 01:00 CST (01:xx happens twice).
"""

from __future__ import annotations

import pendulum
import pytest
import time_machine
from pendulum import Time

from airflow.providers.calendarmanager.timetables import (
    BusinessDayTimetable,
    ValidDayTimetable,
    WeekDayTimetable,
)
from airflow.timetables.base import DataInterval, TimeRestriction

from unit.calendarmanager.conftest import UTC, assert_contiguous_and_increasing, ct, run_catchup


def utc(*args):
    return pendulum.datetime(*args, tz=UTC)


def ts(interval: DataInterval) -> tuple[float, float]:
    """Compare intervals as instants. Python never treats a datetime inside a repeated hour as equal to one
    in another zone (PEP 495), so `==` between Central and UTC values is not usable on 2026-11-01."""
    return interval.start.timestamp(), interval.end.timestamp()


def daily(times, **kw):
    return WeekDayTimetable(
        dag_id="test_dag",
        days_of_the_week=list(range(7)),
        times=times,
        check_holiday=False,
        timezone="America/Chicago",
        **kw,
    )


# -- catchup=True across the switches --------------------------------------------------------------------


def test_fall_back_repeated_hour_is_not_skipped_or_duplicated():
    tt = daily([Time(0, 20), Time(1, 20), Time(2, 20)])
    intervals = run_catchup(tt, ct(2026, 10, 31, 12), 7)
    assert_contiguous_and_increasing(intervals)
    ends = [i.end.in_timezone(UTC) for i in intervals]
    # Nov 1: 00:20 CDT, 01:20 -> second occurrence (CST), 02:20 CST
    assert ends[:3] == [utc(2026, 11, 1, 5, 20), utc(2026, 11, 1, 7, 20), utc(2026, 11, 1, 8, 20)]
    assert [e.in_timezone(ct(2026, 1, 1).timezone).format("HH:mm") for e in ends[:3]] == [
        "00:20",
        "01:20",
        "02:20",
    ]


def test_spring_forward_missing_hour_moves_after_the_gap():
    tt = daily([Time(0, 20), Time(1, 20), Time(2, 20)])
    intervals = run_catchup(tt, ct(2026, 3, 7, 12), 6)
    assert_contiguous_and_increasing(intervals)
    ends = [i.end.in_timezone(UTC) for i in intervals]
    # Mar 8: 00:20 CST, 01:20 CST, 02:20 does not exist -> 03:20 CDT
    assert ends[:3] == [utc(2026, 3, 8, 6, 20), utc(2026, 3, 8, 7, 20), utc(2026, 3, 8, 8, 20)]


def test_slots_collapsing_into_the_same_instant_run_once():
    tt = daily([Time(2, 20), Time(3, 20)])  # both are 03:20 CDT on 2026-03-08
    intervals = run_catchup(tt, ct(2026, 3, 7, 12), 4)
    assert_contiguous_and_increasing(intervals)
    ends = [i.end.in_timezone(UTC) for i in intervals]
    # Mar 8 has a single run at 03:20 CDT; Mar 9 has its normal two (02:20 CDT, 03:20 CDT)
    assert ends[:3] == [utc(2026, 3, 8, 8, 20), utc(2026, 3, 9, 7, 20), utc(2026, 3, 9, 8, 20)]


def test_midnight_slot_is_scheduled():
    # The original timetable could never return 00:00 on a later day.
    intervals = run_catchup(daily([Time(0, 0)]), ct(2026, 10, 30, 12), 4)
    assert_contiguous_and_increasing(intervals)
    assert [i.end.in_timezone(ct(2026, 1, 1).timezone).format("YYYY-MM-DD HH:mm") for i in intervals] == [
        "2026-10-31 00:00",
        "2026-11-01 00:00",
        "2026-11-02 00:00",
        "2026-11-03 00:00",
    ]


def test_every_timetable_keeps_wall_clock_time_across_both_switches(holidays_file):
    timetables = {
        "weekday": WeekDayTimetable(
            dag_id="test_dag",
            days_of_the_week=list(range(7)),
            times=[Time(8, 0)],
            holidays_filepath=holidays_file,
            timezone="America/Chicago",
        ),
        "validday": ValidDayTimetable(
            dag_id="test_dag",
            valid_indices=[1, 8, 31],
            time=Time(8, 0),
            holidays_filepath=holidays_file,
            timezone="America/Chicago",
        ),
        "businessday": BusinessDayTimetable(
            dag_id="test_dag",
            business_days_index=[1, 2],
            hour=8,
            holidays_filepath=holidays_file,
            timezone="America/Chicago",
        ),
    }
    for name, tt in timetables.items():
        intervals = run_catchup(tt, ct(2026, 2, 1), 400 if name == "weekday" else 40)
        assert_contiguous_and_increasing(intervals)
        for i in intervals:
            local = i.end.in_timezone(ct(2026, 1, 1).timezone)
            assert (local.hour, local.minute) == (8, 0), f"{name}: {local}"


# -- catchup=False: scheduler / Dag processor race --------------------------------------------------------


def evaluate(tt, last: DataInterval | None, now: pendulum.DateTime, start=None):
    restriction = TimeRestriction(earliest=start or ct(2026, 1, 1), latest=None, catchup=False)
    with time_machine.travel(now.timestamp(), tick=False):
        return tt.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)


@pytest.mark.parametrize(
    ("slot", "processor_at"),
    [
        # ordinary day
        (ct(2026, 10, 20, 8, 0), ct(2026, 10, 20, 8, 0, 1)),
        # fall back: the slot 01:20 resolves to CST (07:20Z); the processor looks at 01:25 CDT (06:25Z), an
        # hour BEFORE the slot, although the wall clock already reads later than 01:20.
        (ct(2026, 11, 1, 1, 20), utc(2026, 11, 1, 6, 25)),
        # fall back: just after the slot, now on the second 01:xx
        (ct(2026, 11, 1, 1, 20), utc(2026, 11, 1, 7, 20).add(seconds=2)),
        # spring forward: 02:20 does not exist, slot is 03:20 CDT
        (ct(2026, 3, 8, 2, 20), utc(2026, 3, 8, 8, 20).add(seconds=2)),
    ],
)
def test_processor_does_not_skip_a_slot_the_scheduler_has_not_created_yet(slot, processor_at):
    tt = daily([Time(slot.hour, slot.minute)])
    previous_end = slot.subtract(days=1)
    last = DataInterval(previous_end.subtract(days=1), previous_end)  # last created run

    if processor_at < slot:
        # Before the slot nothing is due: the interval spanning now is returned, ending at the slot.
        info = evaluate(tt, last, processor_at)
        assert info.data_interval.end.timestamp() == slot.timestamp()
        assert info.run_after.timestamp() > processor_at.timestamp()
        return

    # After the slot, before the scheduler created the run: the due interval must survive the evaluation.
    info = evaluate(tt, last, processor_at)
    assert ts(info.data_interval) == ts(DataInterval(previous_end, slot))
    assert info.run_after.timestamp() <= processor_at.timestamp(), (
        "create_after stays in the past so the scheduler creates the run"
    )

    # The scheduler creates that run and re-evaluates: the next interval spans now and ends tomorrow.
    nxt = evaluate(tt, info.data_interval, processor_at.add(seconds=1))
    assert nxt.data_interval.start.timestamp() == slot.timestamp()
    assert nxt.data_interval.end.timestamp() > processor_at.timestamp()
    assert nxt.run_after.timestamp() > processor_at.timestamp()


def test_missed_slot_outside_the_guard_window_is_not_backfilled():
    tt = daily([Time(8, 0)])
    slot = ct(2026, 10, 20, 8, 0)
    last = DataInterval(slot.subtract(days=2), slot.subtract(days=1))
    info = evaluate(tt, last, slot.add(minutes=30))  # scheduler was down for 30 minutes
    assert info.data_interval.start == last.end
    assert info.data_interval.end == slot.add(
        days=1
    )  # catchup=False: jump ahead to the interval spanning now


def test_first_run_without_history_ends_at_the_next_slot():
    tt = daily([Time(8, 0)])
    now = ct(2026, 10, 20, 9, 0)
    info = evaluate(tt, None, now)
    assert info.data_interval.start == now
    assert info.data_interval.end == ct(2026, 10, 21, 8, 0)


@pytest.mark.parametrize(
    ("slot", "processor_at"),
    [
        (
            ct(2026, 11, 24, 15, 17),
            ct(2026, 11, 24, 15, 17).add(microseconds=940_000),
        ),  # seen on a live deployment: 0.94 s after
        (
            ct(2026, 11, 1, 1, 20),
            utc(2026, 11, 1, 7, 20).add(seconds=5),
        ),  # the second 01:20 of the repeated hour
        (
            ct(2026, 3, 8, 2, 20),
            utc(2026, 3, 8, 8, 20).add(seconds=5),
        ),  # 02:20 does not exist: the slot is 03:20 CDT
    ],
)
def test_the_first_run_after_unpausing_is_not_skipped_when_the_processor_evaluates_just_after_the_slot(
    slot, processor_at
):
    """
    A Dag with no scheduled run yet (just created or unpaused), catchup=False: the Dag processor re-evaluates in the
    second after the slot, before the scheduler created the run. The slot must stay due, not move to the next one.
    """
    tt = daily([Time(slot.hour, slot.minute)])
    info = evaluate(tt, None, processor_at)
    assert info.data_interval.end.timestamp() == slot.timestamp()
    assert info.run_after.timestamp() <= processor_at.timestamp()  # in the past: the scheduler creates it now
    assert info.data_interval.start.timestamp() == slot.subtract(days=1).timestamp()  # from the slot before
    nxt = evaluate(tt, info.data_interval, processor_at.add(seconds=1))  # after the scheduler created it
    assert nxt.data_interval.start == info.data_interval.end
    assert nxt.run_after.timestamp() > processor_at.timestamp()


def test_the_first_run_guard_only_reaches_back_two_minutes_and_never_before_the_start_date():
    tt = daily([Time(8, 0)])
    slot = ct(2026, 10, 20, 8, 0)
    assert evaluate(tt, None, slot.add(minutes=3)).data_interval.end == slot.add(
        days=1
    )  # longer ago: next slot
    late_start = evaluate(
        tt, None, slot.add(seconds=5), start=slot.add(seconds=1)
    )  # start_date after the slot
    assert late_start.data_interval.end == slot.add(days=1)
    starts_at_slot = evaluate(tt, None, slot.add(seconds=5), start=slot.subtract(hours=1))
    assert starts_at_slot.data_interval == DataInterval(
        slot.subtract(hours=1), slot
    )  # not before the start_date


def test_dag_end_date_is_respected():
    tt = daily([Time(8, 0)])
    restriction = TimeRestriction(earliest=ct(2026, 10, 1), latest=ct(2026, 10, 3), catchup=True)
    last = None
    ends = []
    while (
        info := tt.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
    ) is not None:
        ends.append(info.data_interval.end)
        last = info.data_interval
    assert ends[-1] == ct(2026, 10, 3)
    assert len(ends) == 3


def test_original_wall_clock_arithmetic_returns_a_past_interval_in_the_repeated_hour():
    """
    Why dst_safe is the default. During the second pass through 01:00-01:20 (CST) the original arithmetic reads
    the wall clock, sees 01:00 < 01:20 and returns an interval that ended 40 minutes ago (01:20 CDT), so the
    scheduler would see a run as due on every pass. dst_safe returns the next real slot.
    """
    kwargs = dict(
        dag_id="x",
        days_of_the_week=list(range(7)),
        times=[Time(1, 20)],
        check_holiday=False,
        timezone="America/Chicago",
    )
    last = DataInterval(ct(2026, 10, 30, 1, 20), ct(2026, 10, 31, 1, 20))
    now = utc(2026, 11, 1, 7, 0)  # 01:00 CST, the clock has just gone back from 02:00 CDT

    original = evaluate(WeekDayTimetable(dst_safe=False, **kwargs), last, now)
    assert original.run_after.timestamp() == now.subtract(minutes=40).timestamp()  # 06:20Z, already past

    safe = evaluate(WeekDayTimetable(**kwargs), last, now)
    assert safe.run_after.timestamp() > now.timestamp()
    assert (
        safe.data_interval.end.timestamp() == utc(2026, 11, 1, 7, 20).timestamp()
    )  # the second 01:20, 20 min ahead

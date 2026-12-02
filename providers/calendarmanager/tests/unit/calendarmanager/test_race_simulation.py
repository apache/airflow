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
Scheduler / Dag-processor race, simulated continuously through the real clock changes.

A tiny model of the Airflow database: the Dag processor re-evaluates the timetable on its own cycle and stores the
result as `next_dagrun_*`; the scheduler, on its own cycle, creates the run when `next_dagrun_create_after` has
passed and then re-evaluates. Time advances in 5 second steps across 2026-11-01 (fall back, 01:00-02:00 repeats)
and 2026-03-08 (spring forward, 02:00-03:00 does not exist), with the processor and scheduler cycles started at
different offsets so that the processor evaluates just before, on, and just after a slot in many orders.

Required: every slot gets exactly one Dag run, none skipped, none duplicated.
"""

from __future__ import annotations

import datetime
import itertools
import sys
import time
from unittest import mock

import pendulum
import pytest
import time_machine
from pendulum import Time

from airflow.providers.calendarmanager.timetables import WeekDayTimetable
from airflow.timetables.base import DataInterval, TimeRestriction

from unit.calendarmanager.conftest import UTC, ct

STEP = 5  # seconds


def utc(*args):
    return pendulum.datetime(*args, tz=UTC)


def simulate(
    timetable, start, end, processor_period, processor_phase, scheduler_period, scheduler_phase, first_end
):
    """Run the model from `start` to `end` (UTC); return the data intervals of the runs the scheduler created."""
    restriction = TimeRestriction(earliest=ct(2026, 1, 1), latest=None, catchup=False)
    db = {"last": DataInterval(first_end.subtract(days=1), first_end), "next": None}
    created = []

    def evaluate(as_processor):
        argv = ["airflow", "dag-processor" if as_processor else "scheduler"]
        with mock.patch.object(sys, "argv", argv):
            return timetable.next_dagrun_info(
                last_automated_data_interval=db["last"], restriction=restriction
            )

    # timestamps, not zone-aware datetimes: time-machine resets the process time zone (time.tzset, slow) for those
    with time_machine.travel(start.timestamp(), tick=False) as traveller:
        # the original arithmetic sleeps inside the Dag processor; let the sleep advance the simulated clock
        with mock.patch.object(
            time, "sleep", side_effect=lambda s: traveller.shift(datetime.timedelta(seconds=s))
        ):
            db["next"] = evaluate(True)
            now = start
            while now <= end:
                traveller.move_to(now.timestamp())
                elapsed = int((now - start).total_seconds())
                if (elapsed - scheduler_phase) % scheduler_period == 0:
                    nxt = db["next"]
                    if nxt is not None and nxt.run_after <= pendulum.now("UTC"):
                        created.append(nxt.data_interval)
                        db["last"] = nxt.data_interval
                        db["next"] = evaluate(False)
                if (elapsed - processor_phase) % processor_period == 0:
                    db["next"] = evaluate(True)  # may use time.sleep, which moves the clock
                now = max(now, pendulum.now("UTC")).add(
                    seconds=STEP
                )  # a sleep in the processor moves the clock
    return created


def hourly(**kwargs):
    return WeekDayTimetable(
        dag_id="sim",
        days_of_the_week=list(range(7)),
        times=[Time(h, 20) for h in range(4)],
        check_holiday=False,
        timezone="America/Chicago",
        **kwargs,
    )


# the instants every slot must produce exactly one run for
# fall back: 00:20 CDT, then 01:20 resolves to its second occurrence (CST), 02:20 CST, 03:20 CST; nothing at 06:20Z
FALL_BACK = dict(
    start=utc(2026, 11, 1, 4, 30),
    end=utc(2026, 11, 1, 10, 0),
    first_end=utc(2026, 11, 1, 4, 20),  # the end of the last run created before the window
    slots=[
        utc(2026, 11, 1, 5, 20),
        utc(2026, 11, 1, 7, 20),
        utc(2026, 11, 1, 8, 20),
        utc(2026, 11, 1, 9, 20),
    ],
)
SPRING_FORWARD = dict(
    start=utc(2026, 3, 8, 5, 30),
    end=utc(2026, 3, 8, 9, 30),
    first_end=utc(2026, 3, 8, 5, 20),  # the end of the last run created before the window
    slots=[utc(2026, 3, 8, 6, 20), utc(2026, 3, 8, 7, 20), utc(2026, 3, 8, 8, 20)],
)
# spring forward: 00:20 CST, 01:20 CST; 02:20 (missing) and 03:20 both land on 03:20 CDT = 08:20Z: one run


def check(scenario, processor_phase, scheduler_phase, dst_safe=True):
    runs = simulate(
        hourly(dst_safe=dst_safe),
        scenario["start"], scenario["end"],
        processor_period=30, processor_phase=processor_phase,
        scheduler_period=15, scheduler_phase=scheduler_phase,
        first_end=scenario["first_end"],
    )  # fmt: skip
    return [r.end.timestamp() for r in runs], [s.timestamp() for s in scenario["slots"]], runs


PHASES = list(
    itertools.product([0, 5, 10, 20, 25], [0, 5, 10])
)  # (processor phase, scheduler phase) in seconds


@pytest.mark.parametrize(("name", "scenario"), [("fall back", FALL_BACK), ("spring forward", SPRING_FORWARD)])
@pytest.mark.parametrize(("processor_phase", "scheduler_phase"), PHASES)
def test_every_slot_gets_exactly_one_run_across_the_clock_change(
    name, scenario, processor_phase, scheduler_phase
):
    ends, expected, runs = check(scenario, processor_phase, scheduler_phase)
    assert ends == expected, (
        f"{name}: runs ended at {[datetime.datetime.fromtimestamp(e, tz=datetime.UTC).isoformat() for e in ends]}"
    )
    for a, b in itertools.pairwise(runs):
        assert a.end.timestamp() == b.start.timestamp(), "intervals must be contiguous"


def test_a_slow_scheduler_inside_the_guard_window_still_creates_every_run():
    """The scheduler only looks every 90 s (less than the 2 minute window): the processor must not skip a slot."""
    runs = simulate(
        hourly(), FALL_BACK["start"], FALL_BACK["end"],
        processor_period=30, processor_phase=3, scheduler_period=90, scheduler_phase=40,
        first_end=FALL_BACK["first_end"],
    )  # fmt: skip
    assert [r.end.timestamp() for r in runs] == [s.timestamp() for s in FALL_BACK["slots"]]


def test_the_simulation_detects_the_race_when_the_guard_is_removed(monkeypatch):
    """Sensitivity check: the processor's cycle lands on the slot just before the scheduler's, so without the
    guard the processor moves `next_dagrun_create_after` past the slot and every run is lost."""
    from airflow.providers.calendarmanager.timetables import dst_safe

    monkeypatch.setattr(dst_safe.DstSafeMixin, "_due_end", lambda self, next_start, now: None)
    for scenario in (FALL_BACK, SPRING_FORWARD):
        ends, expected, _ = check(scenario, processor_phase=0, scheduler_phase=5)
        assert ends != expected
        assert len(ends) < len(expected)  # slots were skipped, not merely created late

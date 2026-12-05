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
Airflow's real scheduler code against a real metadata database, with the clock frozen (time-machine) and stepped through
daylight-saving changes and leap days.

Nothing is simulated except the clock: a Dag file is parsed and written to the database as the Dag processor does,
`DagModel.dags_needing_dagruns` picks the Dags the scheduler would act on and `SchedulerJobRunner._create_dag_runs`
creates the runs. The clock advances in small steps and the runs that exist at the end are compared with the slots
computed here with the standard library's zoneinfo (none of the plugin's code).

The Dag processor and the scheduler both evaluate the timetable and may do so in either order, so each scenario is run
in three orders: processor before scheduler at every step, scheduler only (the Dag is parsed once), and scheduler
before processor.

The clock is time-machine, not freezegun: under freezegun, pendulum 3.3 (Airflow 3.4's constraints) converts an instant
in a repeated hour to the wrong offset (07:30 UTC on 2026-11-01 becomes 01:30 CDT, not CST), which made the scheduler
look like it created a run twice. Without freezegun pendulum 3.3 converts correctly.
"""

from __future__ import annotations

import datetime as dt
import textwrap
import zoneinfo

import pytest
import time_machine

from unit.calendarmanager.airflow_compat import make_dagbag, sync_dagbag

UTC = dt.UTC
ORDERS = ["processor_then_scheduler", "scheduler_only", "scheduler_then_processor"]
HEAD = """
import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from pendulum import Time
from airflow.providers.calendarmanager.timetables import {cls}
with DAG("live_{name}", schedule={schedule}, start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), catchup=False,
         max_active_runs=1000):
    EmptyOperator(task_id="t")
"""


def weekday(zone, times, observe_dst=True):
    ts = ", ".join(f"Time({h}, {m})" for h, m in times)
    return "WeekDayTimetable", (
        f'WeekDayTimetable(dag_id="live_{{name}}", days_of_the_week=list(range(7)), times=[{ts}], check_holiday=False, '
        f'timezone="{zone}", observe_dst={observe_dst})'
    )


def expected_daily(zone, times, first_day, last_day):
    """Every local time on every day, as an instant; a time that does not exist moves after the gap, two that land on
    one instant run once, a repeated one runs once, at its second occurrence."""
    tz = zoneinfo.ZoneInfo(zone)
    out, day = set(), first_day
    while day <= last_day:
        for h, m in times:
            naive = dt.datetime(day.year, day.month, day.day, h, m)
            local = naive.replace(tzinfo=tz, fold=1)  # fold=1: the later occurrence of a repeated time
            utc = local.astimezone(UTC)
            if utc.astimezone(tz).replace(tzinfo=None) != naive:  # in a gap: the clock reads later than asked
                utc = (naive.replace(tzinfo=tz, fold=0) + dt.timedelta(0)).astimezone(UTC)
                utc = max(utc, local.astimezone(UTC))
            out.add(utc)
        day += dt.timedelta(days=1)
    return out


def drive(tmp_path, name, cls, schedule, start, end, instants, order):
    """Step the frozen clock from `start` to `end`; return the logical dates... no: the run_after instants created."""
    from sqlalchemy import delete, false, select, update

    from airflow.jobs.job import Job
    from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
    from airflow.models.dag import DagModel
    from airflow.models.dagrun import DagRun
    from airflow.utils.session import create_session

    dag_id = f"live_{name}"
    (tmp_path / f"{name}.py").write_text(
        textwrap.dedent(HEAD).format(cls=cls, name=name, schedule=schedule.format(name=name))
    )
    with create_session() as session:
        session.execute(delete(DagRun).where(DagRun.dag_id == dag_id))
        session.execute(delete(DagModel).where(DagModel.dag_id == dag_id))
    runner = SchedulerJobRunner(job=Job(), num_runs=1)

    def processor():
        sync_dagbag(make_dagbag(tmp_path))

    def scheduler():
        with create_session() as session:
            # DagModel.dags_needing_dagruns compares with the database's own clock (SQL now()), which time-machine cannot
            # move; this is its query with the frozen Python clock. Run creation itself is Airflow's, unchanged.
            due = session.scalars(
                select(DagModel).where(
                    DagModel.dag_id == dag_id,
                    DagModel.is_paused == false(),
                    DagModel.next_dagrun_create_after <= dt.datetime.now(UTC),
                )
            ).all()
            if due:
                runner._create_dag_runs(due, session)

    with time_machine.travel(start.timestamp(), tick=False) as clock:
        processor()  # the first parse, before the clock starts moving
        with create_session() as session:  # new Dags are paused; unpause like a user would
            session.execute(update(DagModel).where(DagModel.dag_id == dag_id).values(is_paused=False))
        for now in instants:
            clock.move_to(now.timestamp())
            if order == "processor_then_scheduler":
                processor(), scheduler()
            elif order == "scheduler_only":
                scheduler()
            else:
                scheduler(), processor()
    with create_session() as session:
        runs = session.scalars(select(DagRun).where(DagRun.dag_id == dag_id)).all()
        return sorted(r.run_after.astimezone(UTC) for r in runs)


def scenario(zone, times, first_day, last_day, start, end, step=dt.timedelta(minutes=10)):
    cls, schedule = weekday(zone, times)
    pad = dt.timedelta(days=2)  # the clock window spans more local days than the one with the change
    return cls, schedule, expected_daily(zone, times, first_day - pad, last_day + pad), start, end, step


def utc(*a):
    return dt.datetime(*a, tzinfo=UTC)


D = dt.date
SCENARIOS = {
    # US spring forward 2026-03-08 02:00 -> 03:00 Chicago: 02:30 does not exist, 01:30 and 03:30 do
    "chicago_spring_forward": scenario(
        "America/Chicago",
        [(1, 30), (2, 30), (3, 30)],
        D(2026, 3, 8),
        D(2026, 3, 8),
        utc(2026, 3, 7, 12),
        utc(2026, 3, 8, 12),
    ),
    # US fall back 2026-11-01 02:00 -> 01:00 Chicago: 01:30 happens twice and must run once
    "chicago_fall_back": scenario(
        "America/Chicago",
        [(0, 30), (1, 30), (2, 30)],
        D(2026, 11, 1),
        D(2026, 11, 1),
        utc(2026, 10, 31, 12),
        utc(2026, 11, 1, 12),
    ),
    # southern hemisphere: Sydney clocks go back 2026-04-05 and forward 2026-10-04
    "sydney_fall_back": scenario(
        "Australia/Sydney",
        [(2, 30), (3, 30)],
        D(2026, 4, 5),
        D(2026, 4, 5),
        utc(2026, 4, 4, 6),
        utc(2026, 4, 5, 20),
    ),
    "sydney_spring_forward": scenario(
        "Australia/Sydney",
        [(1, 30), (2, 30), (3, 30)],
        D(2026, 10, 4),
        D(2026, 10, 4),
        utc(2026, 10, 3, 6),
        utc(2026, 10, 4, 20),
    ),
    # half-hour DST offset: Lord Howe shifts by 30 minutes, 2026-10-04 02:00 -> 02:30
    "lord_howe_half_hour": scenario(
        "Australia/Lord_Howe",
        [(2, 15), (2, 45)],
        D(2026, 10, 4),
        D(2026, 10, 4),
        utc(2026, 10, 3, 6),
        utc(2026, 10, 4, 20),
    ),
    # leap days: 2028 has 29 February, 2100 does not
    "leap_2028": scenario(
        "UTC",
        [(12, 0)],
        D(2028, 2, 27),
        D(2028, 3, 2),
        utc(2028, 2, 27, 0),
        utc(2028, 3, 2, 23),
        dt.timedelta(minutes=30),
    ),
    "not_leap_2100": scenario(
        "UTC",
        [(12, 0)],
        D(2100, 2, 26),
        D(2100, 3, 2),
        utc(2100, 2, 26, 0),
        utc(2100, 3, 2, 23),
        dt.timedelta(minutes=30),
    ),
    # a leap day that is also a local date in a DST zone (2028 has no change then, so this is a plain local day)
    "leap_2028_tokyo": scenario(
        "Asia/Tokyo",
        [(8, 15), (23, 59)],
        D(2028, 2, 28),
        D(2028, 3, 1),
        utc(2028, 2, 27, 12),
        utc(2028, 3, 1, 20),
        dt.timedelta(minutes=30),
    ),
}


@pytest.mark.parametrize("order", ORDERS)
@pytest.mark.parametrize("name", list(SCENARIOS))
def test_the_real_scheduler_creates_exactly_one_run_per_slot(name, order, tmp_path, airflow_db):
    cls, schedule, expected, start, end, step = SCENARIOS[name]
    # a coarse grid, and a fine one around every slot: just before, at it, and just after the scheduler's 2-minute window
    fine = [s + dt.timedelta(seconds=d) for s in expected for d in (-60, -1, 0, 1, 30, 60, 119, 121, 180)]
    grid, now = [], start
    while now <= end:
        grid.append(now)
        now += step
    instants = sorted(i for i in set(grid) | set(fine) if start <= i <= end)
    got = drive(tmp_path, name.replace("_", ""), cls, schedule, start, end, instants, order)
    # slots past `end` are never reached; slots up to `end` must all exist, once each
    wanted = sorted(s for s in expected if start < s <= end)
    assert got == wanted, (
        f"{name}/{order}: runs {[g.isoformat() for g in got]} != slots {[w.isoformat() for w in wanted]}"
    )

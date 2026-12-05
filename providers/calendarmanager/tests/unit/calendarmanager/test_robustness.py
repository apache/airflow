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
"""Robustness: slot arithmetic fuzzed in several zones, stored timetables always load, data files stay readable."""

from __future__ import annotations

import bisect
import itertools
import json
import os
import random
import stat
import subprocess
import sys

import pendulum
import pytest
from pendulum import Time

from airflow.providers.calendarmanager.timetables import (
    BusinessDayTimetable,
    ValidDayTimetable,
    WeekDayTimetable,
    store,
)
from airflow.providers.calendarmanager.timetables.holidays import MissingHolidaysError
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable

from unit.calendarmanager.conftest import UTC, stored

ZONES = [
    ("America/Chicago", True),
    ("America/Chicago", False),
    ("Australia/Sydney", True),
    ("Europe/London", True),
    ("Asia/Kolkata", True),
]


def schedules(zone, observe):
    z = dict(timezone=zone, observe_dst=observe)
    yield (
        "weekday",
        WeekDayTimetable(
            dag_id="x",
            days_of_the_week=list(range(7)),
            times=[Time(0, 0), Time(1, 30), Time(2, 30), Time(3, 0), Time(23, 30)],
            **z,
        ),
    )
    yield "validday", ValidDayTimetable(dag_id="x", valid_indices=[1, 8, 31], time=Time(1, 30), **z)
    yield (
        "businessday",
        BusinessDayTimetable(dag_id="x", business_days_index=[1, 2, 3], hour=2, minute=30, **z),
    )


def all_slots(tt, first, last):
    slots, day = set(), first
    while day <= last:
        day = tt._valid_date_on_or_after(day)
        if day is None or day > last:
            break
        slots |= {s.timestamp() for s in tt._day_slots(day)}
        day = day.add(days=1)
    return sorted(slots)


def check_against_brute_force(tt):
    ref = all_slots(tt, pendulum.date(2025, 9, 1), pendulum.date(2027, 6, 1))
    floors = []
    # around the northern (March, November) and southern (April, October) clock changes
    for centre in (
        (2026, 3, 8, 8),
        (2026, 11, 1, 6),
        (2026, 4, 4, 16),
        (2026, 10, 3, 16),
        (2026, 3, 29, 1),
        (2026, 10, 25, 1),
    ):
        floors += [pendulum.datetime(*centre, tz=UTC).add(minutes=m) for m in range(-300, 301, 17)]
    rng = random.Random(7)
    floors += [
        pendulum.datetime(2026, 1, 1, tz=UTC).add(seconds=rng.randrange(0, 360 * 86400)) for _ in range(40)
    ]
    for f in floors:
        i = bisect.bisect_right(ref, f.timestamp())
        got = tt._next_end(f)
        assert (got.timestamp() if got else None) == (ref[i] if i < len(ref) else None), f"next after {f}"
        j = bisect.bisect_left(ref, f.timestamp()) - 1
        got = tt._previous_end(f)
        assert (got.timestamp() if got else None) == (ref[j] if j >= 0 else None), f"previous before {f}"


@pytest.mark.parametrize(
    ("zone", "observe"), ZONES, ids=[f"{z}-{'dst' if o else 'standard'}" for z, o in ZONES]
)
def test_next_and_previous_slot_match_brute_force_around_the_clock_changes(zone, observe):
    for _, tt in schedules(zone, observe):
        check_against_brute_force(tt)


def test_named_schedules_match_brute_force_too(volume):
    for zone, observe in ZONES:
        store.save_schedule(
            {
                "name": "fuzz",
                "timezone": zone,
                "observe_dst": observe,
                "times": ["00:00", "01:30", "02:30", "03:00"],
                "rule": {"type": "weekly", "days": list(range(7))},
            }
        )
        check_against_brute_force(NamedScheduleTimetable("fuzz"))


def test_spring_forward_does_not_skip_a_time_that_follows_a_time_in_the_missing_hour():
    from unit.calendarmanager.conftest import ct, run_catchup

    tt = WeekDayTimetable(
        dag_id="x",
        days_of_the_week=list(range(7)),
        times=[Time(2, 30), Time(3, 0)],
        timezone="America/Chicago",
    )
    ends = [i.end.in_timezone(UTC) for i in run_catchup(tt, ct(2026, 3, 7, 12), 3)]
    assert ends[:2] == [
        pendulum.datetime(2026, 3, 8, 8, 0, tz=UTC),
        pendulum.datetime(2026, 3, 8, 8, 30, tz=UTC),
    ]


def test_business_day_deserialize_survives_a_holidays_file_that_lost_the_dag_id(tmp_path):
    path = tmp_path / "holidays.json"
    path.write_text(json.dumps({"x": {"2026": []}}))
    stored = BusinessDayTimetable(
        dag_id="x", business_days_index=[1], hour=8, holidays_filepath=str(path), check_holiday=True
    ).serialize()
    path.write_text(json.dumps({}))
    with pytest.raises(MissingHolidaysError):
        BusinessDayTimetable(
            dag_id="x", business_days_index=[1], hour=8, holidays_filepath=str(path), check_holiday=True
        )
    assert BusinessDayTimetable.deserialize(stored).serialize() == stored  # the scheduler still loads the Dag


def test_atomic_writes_keep_the_file_permissions(tmp_path):
    path = tmp_path / "dates.json"
    path.write_text("{}")
    os.chmod(path, 0o664)
    store.write_json_atomic(str(path), {"a": 1})
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o664  # not mkstemp's 0600
    fresh = tmp_path / "new.json"
    store.write_json_atomic(str(fresh), {"a": 1})
    assert stat.S_IMODE(os.stat(fresh).st_mode) == 0o644
    assert sorted(p.name for p in tmp_path.iterdir()) == ["dates.json", "new.json"]  # no temp files left


def test_a_failed_atomic_write_keeps_the_old_file(tmp_path):
    path = tmp_path / "dates.json"
    store.write_json_atomic(str(path), {"a": 1})
    with pytest.raises(TypeError):
        store.write_json_atomic(str(path), {"a": object()})
    assert json.loads(path.read_text()) == {"a": 1}
    assert [p.name for p in tmp_path.iterdir()] == ["dates.json"]


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write to a read-only directory")
def test_the_plugin_imports_and_reads_when_the_data_volume_is_read_only(tmp_path):
    read_only = tmp_path / "ro"
    read_only.mkdir()
    (read_only / "custom_schedules.json").write_text(
        json.dumps(
            {
                "schedules": {
                    "s": {"timezone": "UTC", "times": ["08:00"], "rule": {"type": "weekly", "days": [0]}}
                }
            }
        )
    )
    read_only.chmod(0o500)
    code = "import airflow.providers.calendarmanager.timetables; from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable as N; print('ok', N('s').summary)"
    try:
        result = subprocess.run(
            [sys.executable, "-c", code],
            env={**os.environ, "AIRFLOW__CALENDARMANAGER__DATA_DIR": str(read_only)},
            capture_output=True, text=True, check=False,
        )  # fmt: skip
    finally:
        read_only.chmod(0o700)
    assert "ok s: every Monday at 08:00 UTC" in result.stdout, result.stderr[-800:]


def test_a_failed_save_leaves_the_saved_file_untouched(volume):
    store.save_schedule({"name": "keep", "times": ["08:00"], "rule": {"type": "weekly", "days": [0]}})
    before = stored("schedules")
    with pytest.raises(store.ScheduleError):
        store.save_schedule({"name": "keep", "times": ["8am"], "rule": {"type": "weekly", "days": [0]}})
    assert stored("schedules") == before


# -- Airflow's timetable contract ---------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("make", "message"),
    [
        (
            lambda: WeekDayTimetable(dag_id="x", days_of_the_week=[], times=[Time(8)]),
            "at least one day of the week",
        ),
        (lambda: WeekDayTimetable(dag_id="x", days_of_the_week=[0], times=[]), "at least one time"),
        (lambda: ValidDayTimetable(dag_id="x", valid_indices=[], time=Time(6)), "at least one day index"),
        (
            lambda: BusinessDayTimetable(dag_id="x", business_days_index=[], hour=8),
            "at least one business day index",
        ),
    ],
)
def test_a_timetable_that_could_never_run_fails_at_dag_parse_with_a_clear_message(make, message):
    with pytest.raises(ValueError, match=message):
        make()


def test_the_scheduler_gets_no_more_runs_instead_of_an_exception_when_no_run_day_is_found(
    caplog, monkeypatch
):
    from airflow.timetables.base import TimeRestriction

    tt = WeekDayTimetable(dag_id="never", days_of_the_week=[0], times=[Time(8)], timezone="UTC")
    monkeypatch.setattr(tt, "_is_run_day", lambda date: False)  # as if no day in the search window qualified
    restriction = TimeRestriction(earliest=pendulum.datetime(2026, 1, 1, tz="UTC"), latest=None, catchup=True)
    assert tt.next_dagrun_info(last_automated_data_interval=None, restriction=restriction) is None
    assert "no valid run day found" in caplog.text
    assert "No further Dag runs are scheduled" in caplog.text


def test_a_manual_run_gets_an_exact_interval_through_airflows_keyword_only_call():
    tt = WeekDayTimetable(dag_id="x", days_of_the_week=[0], times=[Time(8)])
    when = pendulum.datetime(2026, 11, 24, 15, tz="UTC")
    interval = tt.infer_manual_data_interval(run_after=when)
    assert interval.start == interval.end == when


def test_scheduling_logs_only_at_debug_level(caplog):
    """The scheduler evaluates every Dag's timetable often: routine tracing must not fill its logs at INFO."""
    import logging

    from unit.calendarmanager.conftest import run_catchup

    caplog.set_level(logging.INFO)
    timetables = [
        WeekDayTimetable(
            dag_id="w", days_of_the_week=[0, 1, 2, 3, 4], times=[Time(8)], timezone="America/Chicago"
        ),
        ValidDayTimetable(dag_id="v", valid_indices=[1, 15], time=Time(6), timezone="America/Chicago"),
        BusinessDayTimetable(
            dag_id="b", business_days_index=[1], hour=18, from_end=True, timezone="America/Chicago"
        ),
    ]
    for dst_safe in (True, False):
        for tt in timetables:
            tt._dst_safe = dst_safe
            run_catchup(tt, pendulum.datetime(2026, 1, 1, tz="UTC"), 3)
    routine = [
        r
        for r in caplog.records
        if r.levelno == logging.INFO and r.name.startswith("airflow.providers.calendarmanager")
    ]
    assert routine == [], [r.getMessage() for r in routine][:5]
    assert all(r.name != "root" for r in caplog.records), (
        "log through the module's logger, not the root logger"
    )


# -- "every N weeks" keeps its rhythm across year ends ---------------------------------------------------------------


def _fortnightly_fridays(tt, start, count):
    from unit.calendarmanager.conftest import run_catchup

    return [i.end.in_timezone(tt._timezone).date() for i in run_catchup(tt, start, count)]


@pytest.mark.parametrize("offset", [0, 1])
def test_every_other_week_stays_fourteen_days_apart_through_a_53_week_year(offset):
    """2026 has 53 ISO weeks: counting by ISO week number gave a 3-week gap (or two weeks in a row) at New Year."""
    import datetime as dt

    tt = WeekDayTimetable(
        dag_id="x",
        days_of_the_week=[4],
        times=[Time(17)],
        week_interval=2,
        week_offset=offset,
        timezone="Europe/London",
    )
    days = _fortnightly_fridays(tt, pendulum.datetime(2026, 10, 1, tz="UTC"), 30)  # into 2028
    assert {(b - a).days for a, b in itertools.pairwise(days)} == {14}
    assert dt.date(2026, 12, 25) in days if offset == 0 else dt.date(2027, 1, 1) in days


@pytest.mark.parametrize("interval", [2, 3, 4])
def test_every_n_weeks_is_exactly_7n_days_for_years(interval):
    tt = WeekDayTimetable(
        dag_id="x", days_of_the_week=[0], times=[Time(8)], week_interval=interval, timezone="America/Chicago"
    )
    days = _fortnightly_fridays(tt, pendulum.datetime(2025, 1, 1, tz="UTC"), 60)
    assert {(b - a).days for a, b in itertools.pairwise(days)} == {7 * interval}


def test_schedules_saved_before_keep_their_weeks_in_2026():
    """The continuous count equals the ISO week number throughout 2026."""
    import datetime as dt

    from airflow.providers.calendarmanager.timetables.dst_safe import week_number

    day = dt.date(2026, 1, 1)
    while day.year == 2026:
        assert week_number(day) == day.isocalendar()[1], day
        day += dt.timedelta(days=1)
    assert week_number(dt.date(2027, 1, 4)) == 54  # and carries on instead of restarting at 1


@pytest.mark.parametrize("dst_safe", [True, False])
def test_a_dag_without_start_date_keeps_scheduling_after_its_first_run(dst_safe):
    """Before, max(None, previous end) raised a TypeError that was read as 'nothing to schedule'."""
    import pendulum
    from pendulum import Time

    from airflow.providers.calendarmanager.timetables import WeekDayTimetable
    from airflow.timetables.base import DataInterval, TimeRestriction

    tt = WeekDayTimetable(
        dag_id="x", days_of_the_week=[0, 1, 2, 3, 4], times=[Time(8, 0)], timezone="UTC", dst_safe=dst_safe
    )
    previous = DataInterval(
        pendulum.datetime(2026, 12, 1, 8, tz="UTC"), pendulum.datetime(2026, 12, 2, 8, tz="UTC")
    )
    info = tt.next_dagrun_info(
        last_automated_data_interval=previous,
        restriction=TimeRestriction(earliest=None, latest=None, catchup=True),
    )
    assert info is not None
    assert info.data_interval.start == previous.end

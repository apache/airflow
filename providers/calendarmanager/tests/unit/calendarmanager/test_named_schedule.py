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
"""Schedules saved from the UI calendar page: the store, the holiday list, and NamedScheduleTimetable."""

from __future__ import annotations

import bisect
import datetime
import json
import threading

import pendulum
import pytest
from pendulum import Time

from airflow.providers.calendarmanager.timetables import WeekDayTimetable, store
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable, upcoming_runs

from unit.calendarmanager.conftest import UTC, ct, run_catchup, store_raw, stored

D = datetime.date


def definition(name="demo", rule=None, times=("08:00",), **kw):
    return {
        "name": name,
        "timezone": "America/Chicago",
        "times": list(times),
        "rule": rule or {"type": "weekly", "days": [0, 1, 2, 3, 4]},
        **kw,
    }


def days(tt, start, n):
    return [i.end.in_timezone(tt._timezone).date() for i in run_catchup(tt, start, n)]


# -- validation -------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda d: d.update(name="1bad"), "Name must start"),
        (lambda d: d.update(name="has space"), "Name must start"),
        (lambda d: d.update(name="x" * 65), "Name must start"),
        (lambda d: d.update(times=[]), "1 to 24 times"),
        (lambda d: d.update(times=["8am"]), "HH:MM"),
        (lambda d: d.update(times=["24:00"]), "HH:MM"),
        (lambda d: d.update(timezone="Mars/Base"), "not a known time zone"),
        (lambda d: d.update(observe_dst="no"), "true or false"),
        (lambda d: d.update(rule={"type": "dates", "dates": []}), "at least one day"),
        (lambda d: d.update(rule={"type": "dates", "dates": ["2026-13-01"]}), "not a date"),
        (lambda d: d.update(rule={"type": "dates", "dates": ["1999-01-01"]}), "between 2000 and 2100"),
        (lambda d: d.update(rule={"type": "weekly", "days": [7]}), "0 to 6"),
        (lambda d: d.update(rule={"type": "weekly", "days": [0], "week_interval": 0}), "1 to 52"),
        (lambda d: d.update(rule={"type": "monthly", "days": [32]}), "1 to 31"),
        (lambda d: d.update(rule={"type": "monthly", "days": [31], "months": [4, 6]}), "never occurs"),
        (lambda d: d.update(rule={"type": "business", "index": [24]}), "1 to 23"),
        (lambda d: d.update(rule={"type": "nope"}), "rule.type"),
        (lambda d: d.update(skip_holidays="yes"), "true or false"),
        (lambda d: d.update(description="x" * 501), "500 characters"),
    ],
)
def test_bad_definitions_are_refused_with_a_message(mutate, message):
    bad = definition()
    mutate(bad)
    with pytest.raises(store.ScheduleError, match=message):
        store.validate_definition(bad)


def test_a_definition_is_made_canonical():
    clean = store.validate_definition(
        definition(
            rule={"type": "dates", "dates": ["2026-12-02", "2026-12-01", "2026-12-02"]},
            times=["09:30", "08:00", "08:00"],
        )
    )
    assert clean["rule"]["dates"] == ["2026-12-01", "2026-12-02"]
    assert clean["times"] == ["08:00", "09:30"]
    assert clean["skip_holidays"] is False


def test_the_description_is_in_words():
    assert store.describe(store.validate_definition(definition())) == (
        "every Monday, Tuesday, Wednesday, Thursday, Friday at 08:00 America/Chicago (daylight saving time observed)"
    )
    text = store.describe(
        store.validate_definition(
            definition(
                rule={"type": "business", "index": [1, 2], "from_end": True, "months": [3, 6]},
                skip_holidays=True,
            )
        )
    )
    assert text == (
        "the 1st, 2nd business days counted from the end of the month in Mar, Jun at 08:00 "
        "America/Chicago (daylight saving time observed), skipping holidays"
    )


# -- the store --------------------------------------------------------------------------------------------------------


def test_save_get_list_delete_round_trip(volume):
    assert store.list_schedules() == []
    saved = store.save_schedule(definition("a_schedule"), user="test_user")
    assert saved["updated_by"] == "test_user"
    assert saved["updated_at"].endswith("+00:00")
    store.save_schedule(definition("b_schedule", times=["07:15"]))
    assert [s["name"] for s in store.list_schedules()] == ["a_schedule", "b_schedule"]
    assert store.get_schedule("b_schedule")["times"] == ["07:15"]
    store.delete_schedule("a_schedule")
    assert [s["name"] for s in store.list_schedules()] == ["b_schedule"]
    with pytest.raises(store.ScheduleNotFound):
        store.get_schedule("a_schedule")
    with pytest.raises(store.ScheduleNotFound):
        store.delete_schedule("a_schedule")


def test_a_hand_edited_invalid_entry_is_skipped_not_fatal(volume, caplog):
    store.save_schedule(definition("good"))
    document = stored("schedules")
    document["schedules"]["broken"] = {
        "timezone": "Mars/Base",
        "times": ["08:00"],
        "rule": {"type": "weekly", "days": [1]},
    }
    document["schedules"]["not_an_object"] = "x"
    store_raw("schedules", json.dumps(document))
    assert [s["name"] for s in store.list_schedules()] == ["good"]
    assert "Ignoring schedule 'broken'" in caplog.text


def test_concurrent_saves_lose_nothing_and_leave_a_valid_file(volume):
    errors = []

    def save(i):
        try:
            store.save_schedule(definition(f"sched_{i}"), user=f"u{i}")
        except Exception as e:  # pragma: no cover
            errors.append(e)

    threads = [threading.Thread(target=save, args=(i,)) for i in range(24)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors
    assert len(store.list_schedules()) == 24
    assert sorted(stored("schedules")["schedules"]) == sorted(f"sched_{i}" for i in range(24))


# -- the holiday list -------------------------------------------------------------------------------------------------


def one_time(day, name=None):
    return {"name": name or day, "rule": {"type": "date", "date": day}}


THANKSGIVING = {"name": "Thanksgiving", "rule": {"type": "nth_weekday", "month": 11, "weekday": 3, "nth": 4}}
NEW_YEAR = {
    "name": "New Year",
    "rule": {"type": "fixed", "month": 1, "day": 1, "observance": "nearest_weekday"},
}


def test_there_are_no_holidays_until_someone_adds_them_and_none_again_when_cleared(volume):
    assert store.get_holidays() == []
    assert store.holiday_days(2026) == frozenset()
    saved = store.save_holidays([THANKSGIVING, NEW_YEAR])
    assert [(h["name"], h["kind"], h["how"]) for h in saved] == [
        ("Thanksgiving", "Calculated", "Calculated: the 4th Thursday of November"),
        (
            "New Year",
            "Fixed date",
            "Fixed date: January 1 every year; Saturday moves to Friday, Sunday to Monday",
        ),
    ]
    assert store.holiday_days(2026) == {D(2026, 1, 1), D(2026, 11, 26)}
    assert store.holiday_days(2027) == {
        D(2027, 1, 1),
        D(2027, 11, 25),
        D(2027, 12, 31),
    }  # 1 Jan 2028 is a Saturday
    assert store.save_holidays([]) == []
    assert stored("holidays") == {"holidays": []}


@pytest.mark.parametrize(
    "bad",
    ["not a list", [{"name": "x"}], [one_time("2026-02-30")], [THANKSGIVING, {"rule": NEW_YEAR["rule"]}]],
)
def test_bad_holiday_lists_are_refused_and_nothing_is_written(volume, bad):
    with pytest.raises(store.ScheduleError):
        store.save_holidays(bad)
    assert not (stored("holidays") or {}).get("holidays")  # nothing was written (no file, or an empty table)


def test_holidays_never_run_out_because_they_are_rules(volume):
    store.save_holidays([THANKSGIVING])
    assert store.holiday_days(2050) == {D(2050, 11, 24)}
    assert store.holidays_between(D(2049, 11, 1), D(2050, 11, 30)) == [
        {"date": "2049-11-25", "name": "Thanksgiving"}, {"date": "2050-11-24", "name": "Thanksgiving"}
    ]  # fmt: skip


# -- the timetable ----------------------------------------------------------------------------------------------------


def test_picked_days_run_exactly_on_those_days_at_those_times(volume):
    picked = ["2026-12-01", "2026-12-03", "2027-01-15"]
    store.save_schedule(definition("picked", {"type": "dates", "dates": picked}, times=["08:00", "17:30"]))
    tt = NamedScheduleTimetable("picked")
    runs = [r for r in upcoming_runs(tt, 6, start=ct(2026, 11, 20))]
    assert [r[:16] for r in runs] == [
        "2026-12-01T08:00", "2026-12-01T17:30", "2026-12-03T08:00", "2026-12-03T17:30", "2027-01-15T08:00", "2027-01-15T17:30"
    ]  # fmt: skip
    assert upcoming_runs(tt, 9, start=ct(2026, 11, 20))[6:] == []  # nothing after the last picked day


def test_a_picked_day_inside_the_repeated_hour_runs_once(volume):
    store.save_schedule(definition("fall_back", {"type": "dates", "dates": ["2026-11-01"]}, times=["01:30"]))
    runs = upcoming_runs(NamedScheduleTimetable("fall_back"), 3, start=ct(2026, 10, 25))
    assert runs == ["2026-11-01T01:30:00-06:00"]  # the second 01:30, in CST


def test_weekly_every_other_friday_equals_the_sample_weekday_timetable(volume):
    store.save_schedule(
        definition("fridays", {"type": "weekly", "days": [4], "week_interval": 2}, times=["17:00"])
    )
    mine = days(NamedScheduleTimetable("fridays"), ct(2026, 1, 1), 20)
    sample = days(
        WeekDayTimetable(
            dag_id="x", days_of_the_week=[4], times=[Time(17, 0)], week_interval=2, check_holiday=False
        ),
        ct(2026, 1, 1),
        20,
    )
    assert mine == sample


def test_monthly_days_from_the_start_and_from_the_end(volume):
    store.save_schedule(definition("mid_and_last", {"type": "monthly", "days": [15]}))
    store.save_schedule(definition("last_two", {"type": "monthly", "days": [1, 2], "from_end": True}))
    assert days(NamedScheduleTimetable("mid_and_last"), ct(2026, 1, 1), 3) == [
        D(2026, 1, 15),
        D(2026, 2, 15),
        D(2026, 3, 15),
    ]
    assert days(NamedScheduleTimetable("last_two"), ct(2026, 1, 1), 4) == [
        D(2026, 1, 30),
        D(2026, 1, 31),
        D(2026, 2, 27),
        D(2026, 2, 28),
    ]


def test_business_days_are_every_monday_to_friday_and_skip_holidays_only_when_asked(volume):
    store.save_schedule(definition("first_bd", {"type": "business", "index": [1]}))
    store.save_schedule(definition("first_bd_h", {"type": "business", "index": [1]}, skip_holidays=True))
    store.save_holidays([NEW_YEAR])
    assert days(NamedScheduleTimetable("first_bd"), ct(2026, 12, 15), 2) == [D(2027, 1, 1), D(2027, 2, 1)]
    assert days(NamedScheduleTimetable("first_bd_h"), ct(2026, 12, 15), 2) == [D(2027, 1, 4), D(2027, 2, 1)]


def test_skip_holidays_removes_a_picked_or_weekly_day(volume):
    store.save_schedule(definition("mondays", {"type": "weekly", "days": [0]}, skip_holidays=True))
    store.save_holidays([one_time("2026-12-28", "Office closed")])
    # Monday 2026-12-28 is a holiday, so the run after Dec 21 is Jan 4
    assert days(NamedScheduleTimetable("mondays"), ct(2026, 12, 20), 2) == [D(2026, 12, 21), D(2027, 1, 4)]


def test_utc_schedules_run_at_the_same_utc_time_all_year(volume):
    store.save_schedule(
        definition("utc_job", {"type": "weekly", "days": [0]}, times=["14:00"], timezone="UTC")
    )
    runs = upcoming_runs(NamedScheduleTimetable("utc_job"), 60, start=ct(2026, 1, 1))
    assert {r[11:] for r in runs} == {"14:00:00+00:00"}


def test_an_edit_in_the_ui_reaches_an_existing_timetable_without_a_restart(volume):
    store.save_schedule(definition("live", {"type": "weekly", "days": [0]}, times=["08:00"]))
    tt = NamedScheduleTimetable("live")
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0][:16] == "2026-12-07T08:00"
    store.save_schedule(definition("live", {"type": "weekly", "days": [2]}, times=["09:45"], timezone="UTC"))
    instant = pendulum.parse(upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0])
    assert instant == pendulum.datetime(2026, 12, 2, 9, 45, tz="UTC")  # Wednesday 09:45 UTC after the edit
    assert tt.summary.startswith("live: every Wednesday at 09:45 UTC")


def test_a_missing_schedule_fails_at_dag_parse_but_never_when_loading_a_stored_dag(volume, caplog):
    with pytest.raises(store.ScheduleNotFound, match="Timetable designer page"):
        NamedScheduleTimetable("not_saved")
    store.save_schedule(definition("soon_gone"))
    stored = NamedScheduleTimetable("soon_gone").serialize()
    store.delete_schedule("soon_gone")
    restored = NamedScheduleTimetable.deserialize(stored)  # the scheduler loads the Dag
    assert restored.summary == "soon_gone (not saved)"
    from airflow.timetables.base import TimeRestriction

    info = restored.next_dagrun_info(
        last_automated_data_interval=None,
        restriction=TimeRestriction(earliest=ct(2026, 12, 1), latest=None, catchup=True),
    )
    assert info is None  # no runs, no crash
    store.save_schedule(definition("soon_gone"))
    assert upcoming_runs(restored, 1, start=ct(2026, 12, 1))  # saving it again brings the runs back


def test_only_the_name_is_serialized_and_it_round_trips(volume):
    store.save_schedule(definition("ser"))
    tt = NamedScheduleTimetable("ser")
    assert tt.serialize() == {"name": "ser"}
    restored = NamedScheduleTimetable.deserialize(json.loads(json.dumps(tt.serialize())))
    assert upcoming_runs(restored, 3, start=ct(2026, 12, 1)) == upcoming_runs(tt, 3, start=ct(2026, 12, 1))


def test_an_unsaved_preview_definition_is_never_serialized_or_saved(volume):
    tt = NamedScheduleTimetable("preview_only", definition=definition("preview_only"))
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))
    with pytest.raises(ValueError, match="unsaved"):
        tt.serialize()
    assert store.list_schedules() == []


def test_the_timetable_registers_and_summarises_for_the_airflow_ui(volume):
    store.save_schedule(definition("ui", description="Close the books"))
    tt = NamedScheduleTimetable("ui")
    assert tt.description == "Close the books"
    assert (
        tt.summary
        == "ui: every Monday, Tuesday, Wednesday, Thursday, Friday at 08:00 America/Chicago (daylight saving time observed)"
    )


def slots(tt, first, last):
    out, day = set(), first
    while day <= last:
        day = tt._valid_date_on_or_after(day)
        if day is None or day > last:
            break
        out |= {s.timestamp() for s in tt._day_slots(day)}
        day = day.add(days=1)
    return sorted(out)


def test_next_and_previous_slot_match_brute_force_around_the_clock_changes(volume):
    store.save_schedule(
        definition(
            "fuzz",
            {"type": "weekly", "days": list(range(7))},
            times=["00:00", "01:30", "02:30", "03:00", "23:30"],
        )
    )
    tt = NamedScheduleTimetable("fuzz")
    ref = slots(tt, pendulum.date(2025, 10, 1), pendulum.date(2027, 3, 1))
    for centre in (pendulum.datetime(2026, 3, 8, 8, tz=UTC), pendulum.datetime(2026, 11, 1, 6, tz=UTC)):
        for minutes in range(-300, 301, 13):
            floor = centre.add(minutes=minutes)
            i = bisect.bisect_right(ref, floor.timestamp())
            assert (tt._next_end(floor).timestamp() if tt._next_end(floor) else None) == (
                ref[i] if i < len(ref) else None
            )
            j = bisect.bisect_left(ref, floor.timestamp()) - 1
            assert (tt._previous_end(floor).timestamp() if tt._previous_end(floor) else None) == (
                ref[j] if j >= 0 else None
            )


def test_a_dag_without_a_start_date_counts_from_now_and_ends_after_the_last_picked_day(volume):
    """What `airflow dags next-execution` asks: no start date, no history."""
    from airflow.timetables.base import TimeRestriction

    store.save_schedule(definition("no_start", {"type": "dates", "dates": ["2099-01-04", "2099-01-05"]}))
    tt = NamedScheduleTimetable("no_start")
    asking = TimeRestriction(earliest=None, latest=None, catchup=True)
    first = tt.next_dagrun_info(last_automated_data_interval=None, restriction=asking)
    assert first.run_after.in_timezone("America/Chicago").format("YYYY-MM-DD HH:mm") == "2099-01-04 08:00"
    second = tt.next_dagrun_info(last_automated_data_interval=first.data_interval, restriction=asking)
    assert second.run_after.in_timezone("America/Chicago").format("YYYY-MM-DD") == "2099-01-05"
    assert tt.next_dagrun_info(last_automated_data_interval=second.data_interval, restriction=asking) is None


def test_a_calculated_holiday_added_later_reaches_an_existing_schedule_without_a_restart(volume):
    store.save_schedule(definition("thursdays", {"type": "weekly", "days": [3]}, skip_holidays=True))
    tt = NamedScheduleTimetable("thursdays")
    assert days(tt, ct(2026, 11, 20), 2) == [D(2026, 11, 26), D(2026, 12, 3)]
    store.save_holidays([THANKSGIVING])
    assert days(tt, ct(2026, 11, 20), 2) == [
        D(2026, 12, 3),
        D(2026, 12, 10),
    ]  # the 4th Thursday is skipped from now on
    assert days(tt, ct(2030, 11, 20), 2) == [
        D(2030, 11, 21),
        D(2030, 12, 5),
    ]  # every later year too: 28 Nov 2030 is skipped


# -- business hours ---------------------------------------------------------------------------------------------------

HOURLY = {"start": "09:00", "end": "17:00", "every_minutes": 60}


def test_business_hours_run_every_n_minutes_from_start_to_end_on_the_chosen_days(volume):
    store.save_schedule(
        definition("office", {"type": "weekly", "days": [0, 1, 2, 3, 4]}, times=[], business_hours=HOURLY)
    )
    saved = store.get_schedule("office")
    assert saved["times"] == []
    assert saved["business_hours"] == HOURLY
    assert store.run_times(saved) == [
        "09:00",
        "10:00",
        "11:00",
        "12:00",
        "13:00",
        "14:00",
        "15:00",
        "16:00",
        "17:00",
    ]
    runs = upcoming_runs(
        NamedScheduleTimetable("office"), 10, start=ct(2026, 12, 4, 16, 30)
    )  # a Friday afternoon
    assert [r[:16] for r in runs] == ["2026-12-04T17:00"] + [
        f"2026-12-07T{h:02d}:00" for h in range(9, 18)
    ]  # then Monday


def test_business_hours_are_described_in_words(volume):
    text = store.describe(
        store.validate_definition(
            definition(times=[], business_hours={"start": "08:30", "end": "18:00", "every_minutes": 30})
        )
    )
    assert (
        text
        == "every Monday, Tuesday, Wednesday, Thursday, Friday - every 30 minutes from 08:30 to 18:00 America/Chicago (daylight saving time observed)"
    )


def test_an_end_that_is_not_on_the_step_is_not_reached():
    assert store.business_hour_times({"start": "09:00", "end": "10:00", "every_minutes": 25}) == [
        "09:00",
        "09:25",
        "09:50",
    ]


@pytest.mark.parametrize(
    ("hours", "message"),
    [
        ({"start": "17:00", "end": "09:00", "every_minutes": 60}, "end after they start"),
        ({"start": "09:00", "end": "09:00", "every_minutes": 60}, "end after they start"),
        ({"start": "9am", "end": "17:00", "every_minutes": 60}, "HH:MM"),
        ({"start": "09:00", "end": "17:00", "every_minutes": 4}, "5 to 720"),
        ({"start": "09:00", "end": "17:00", "every_minutes": "60"}, "5 to 720"),
        ({"start": "09:00", "end": "17:00"}, "5 to 720"),
        ("9 to 5", "must be an object"),
    ],
)
def test_bad_business_hours_are_refused(hours, message):
    with pytest.raises(store.ScheduleError, match=message):
        store.validate_definition(definition(times=[], business_hours=hours))


def test_without_business_hours_times_are_still_required():
    with pytest.raises(store.ScheduleError, match="or business hours"):
        store.validate_definition(definition(times=[]))
    assert store.validate_definition(definition())["business_hours"] is None


def test_every_5_minutes_all_day_is_the_most_allowed():
    whole_day = {"start": "00:00", "end": "23:55", "every_minutes": 5}
    assert (
        len(store.run_times(store.validate_definition(definition(times=[], business_hours=whole_day)))) == 288
    )


def test_business_hours_across_the_spring_forward_gap_run_once_per_real_instant(volume):
    hours = {"start": "01:00", "end": "04:00", "every_minutes": 30}
    store.save_schedule(
        definition("gap", {"type": "dates", "dates": ["2027-03-14"]}, times=[], business_hours=hours)
    )
    runs = upcoming_runs(NamedScheduleTimetable("gap"), 10, start=ct(2027, 3, 13))
    # 02:00 and 02:30 do not exist on 14 March 2027 and fall on 03:00 and 03:30 CDT, which run once each
    assert runs == ["2027-03-14T01:00:00-06:00", "2027-03-14T01:30:00-06:00", "2027-03-14T03:00:00-05:00",
                    "2027-03-14T03:30:00-05:00", "2027-03-14T04:00:00-05:00"]  # fmt: skip


def test_an_edit_from_times_to_business_hours_reaches_an_existing_timetable(volume):
    store.save_schedule(definition("switch", {"type": "dates", "dates": ["2099-01-05"]}, times=["08:00"]))
    tt = NamedScheduleTimetable("switch")
    assert len(upcoming_runs(tt, 10, start=ct(2099, 1, 1))) == 1
    store.save_schedule(
        definition("switch", {"type": "dates", "dates": ["2099-01-05"]}, times=[], business_hours=HOURLY)
    )
    assert len(upcoming_runs(tt, 20, start=ct(2099, 1, 1))) == 9


def test_a_saved_every_other_week_schedule_keeps_its_rhythm_across_new_year(volume):
    store.save_schedule(
        definition(
            "fortnightly",
            {"type": "weekly", "days": [4], "week_interval": 2},
            times=["17:00"],
            timezone="Europe/London",
        )
    )
    got = days(NamedScheduleTimetable("fortnightly"), ct(2026, 11, 1), 8)
    assert got == [
        D(2026, 11, 13),
        D(2026, 11, 27),
        D(2026, 12, 11),
        D(2026, 12, 25),
        D(2027, 1, 8),
        D(2027, 1, 22),
        D(2027, 2, 5),
        D(2027, 2, 19),
    ]


def test_picked_days_skipping_holidays_are_found_however_far_ahead(volume):
    """Found by the differential test: with skip_holidays, a picked day more than 8 years ahead was never found."""
    store.save_holidays([{"name": "Closed", "rule": {"type": "date", "date": "2041-03-04"}}])
    store.save_schedule(
        definition(
            "far", {"type": "dates", "dates": ["2041-03-04", "2041-03-05", "2099-12-31"]}, skip_holidays=True
        )
    )
    tt = NamedScheduleTimetable("far")
    assert days(tt, ct(2026, 1, 1), 2) == [D(2041, 3, 5), D(2099, 12, 31)]  # 2041-03-04 is a holiday: skipped
    assert tt.get_previous_valid_date(pendulum.date(2041, 3, 4)) is None
    assert tt.get_previous_valid_date(pendulum.date(2050, 1, 1)) == pendulum.date(2041, 3, 5)


def test_a_business_day_schedule_skips_the_spring_festival(volume):
    """The 1st business day of February 2026 in China, with Chinese New Year's Eve to the 3rd day as holidays."""
    store.save_holidays([
        {"name": "Eve", "rule": {"type": "lunar", "month": 1, "day": 1, "offset": -1}},
        *({"name": f"Spring Festival {d}", "rule": {"type": "lunar", "month": 1, "day": d}} for d in (1, 2, 3)),
    ])  # fmt: skip
    rule = {"type": "business", "index": [11], "from_end": False, "months": [2]}
    store.save_schedule(definition("feb_11th_bd", rule, timezone="Asia/Shanghai", skip_holidays=True))
    store.save_schedule(definition("feb_11th_bd_all", rule, timezone="Asia/Shanghai"))
    # February 2026 business days: 2-6, 9-13, then 16 (eve), 17-19 (festival) are holidays, so the 11th is the 20th
    assert days(NamedScheduleTimetable("feb_11th_bd"), ct(2026, 1, 1), 1) == [D(2026, 2, 20)]
    assert days(NamedScheduleTimetable("feb_11th_bd_all"), ct(2026, 1, 1), 1) == [D(2026, 2, 16)]

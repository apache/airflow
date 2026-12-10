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
"""Holidays that belong to one schedule: different schedules skip different days."""

from __future__ import annotations

import datetime
import importlib.util
import json
import pathlib

import pytest

from airflow.providers.calendarmanager.timetables import store
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable

from unit.calendarmanager.conftest import ct, run_catchup, stored

D = datetime.date
NEW_YEAR = {"name": "New Year's Day", "rule": {"type": "fixed", "month": 1, "day": 1, "observance": "none"}}
SATURDAY_CHRISTMAS = {
    "name": "Christmas (observed)",
    "rule": {"type": "fixed", "month": 12, "day": 25, "observance": "next_weekday"},
}


def one_time(day: str, name: str = "Closure") -> dict:
    return {"name": name, "rule": {"type": "date", "date": day}}


def definition(name, rule=None, **extra) -> dict:
    return {
        "name": name,
        "timezone": "America/Chicago",
        "times": ["08:00"],
        "rule": rule or {"type": "business", "index": [1]},
        **extra,
    }


def runs(name: str, start, n: int = 2) -> list[datetime.date]:
    tt = NamedScheduleTimetable(name)
    return [i.end.in_timezone(tt._timezone).date() for i in run_catchup(tt, start, n)]


# -- each schedule skips its own holidays ----------------------------------------------------------------------------------


def test_two_schedules_skip_different_holidays(volume):
    # the first business day of a month: 1 January 2027 is a Friday
    store.save_schedule(definition("us_style", skip_holidays=True, holidays=[NEW_YEAR]))
    store.save_schedule(definition("other_calendar", skip_holidays=True, holidays=[one_time("2027-01-04")]))
    assert runs("us_style", ct(2026, 12, 15)) == [D(2027, 1, 4), D(2027, 2, 1)]  # New Year's Day skipped
    assert runs("other_calendar", ct(2026, 12, 15)) == [D(2027, 1, 1), D(2027, 2, 1)]  # only 4 January is


def test_a_weekly_schedule_skips_only_its_own_closure(volume):
    rule = {"type": "weekly", "days": [0]}
    store.save_schedule(definition("mondays_a", rule, skip_holidays=True, holidays=[one_time("2026-12-28")]))
    store.save_schedule(definition("mondays_b", rule, skip_holidays=True, holidays=[one_time("2027-01-04")]))
    assert runs("mondays_a", ct(2026, 12, 20)) == [D(2026, 12, 21), D(2027, 1, 4)]
    assert runs("mondays_b", ct(2026, 12, 20)) == [D(2026, 12, 21), D(2026, 12, 28)]


def test_a_schedule_does_not_skip_its_holidays_unless_asked(volume):
    store.save_schedule(definition("off", skip_holidays=False, holidays=[NEW_YEAR]))
    assert runs("off", ct(2026, 12, 15)) == [D(2027, 1, 1), D(2027, 2, 1)]


def test_a_schedules_own_list_wins_over_the_shared_list_even_when_it_is_empty(volume):
    store.save_holidays([NEW_YEAR])
    store.save_schedule(definition("none_of_its_own_days", skip_holidays=True, holidays=[]))
    store.save_schedule(definition("shared_one", skip_holidays=True))  # no holidays key: the shared list
    assert runs("none_of_its_own_days", ct(2026, 12, 15)) == [D(2027, 1, 1), D(2027, 2, 1)]
    assert runs("shared_one", ct(2026, 12, 15)) == [D(2027, 1, 4), D(2027, 2, 1)]


def test_a_holiday_moved_off_a_weekend_is_found_across_the_year_end(volume):
    # 25 December 2027 is a Saturday: observed on Monday the 27th; 2022's Sunday 25th is observed on Monday the 26th
    rule = {"type": "weekly", "days": [0]}
    store.save_schedule(definition("mondays", rule, skip_holidays=True, holidays=[SATURDAY_CHRISTMAS]))
    assert runs("mondays", ct(2027, 12, 20), 2) == [D(2027, 12, 20), D(2028, 1, 3)]  # 27 December skipped


def test_changing_a_schedules_holidays_reaches_its_existing_timetable(volume):
    store.save_schedule(definition("live", skip_holidays=True, holidays=[NEW_YEAR]))
    tt = NamedScheduleTimetable("live")
    assert [i.end.in_timezone(tt._timezone).date() for i in run_catchup(tt, ct(2026, 12, 15), 1)] == [
        D(2027, 1, 4)
    ]
    store.save_schedule(definition("live", skip_holidays=True, holidays=[]))
    assert [i.end.in_timezone(tt._timezone).date() for i in run_catchup(tt, ct(2026, 12, 15), 1)] == [
        D(2027, 1, 1)
    ]


# -- saving and reading back ---------------------------------------------------------------------------------------------


def test_the_holidays_are_saved_with_the_schedule_and_read_back(volume):
    saved = store.save_schedule(
        definition("kept", skip_holidays=True, holidays=[NEW_YEAR, one_time("2027-03-01")])
    )
    assert [h["name"] for h in saved["holidays"]] == ["New Year's Day", "Closure"]
    assert store.get_schedule("kept")["holidays"] == saved["holidays"]
    assert [h["name"] for h in stored("schedules")["schedules"]["kept"]["holidays"]] == [
        "New Year's Day",
        "Closure",
    ]


def test_a_schedule_saved_without_holidays_has_none_of_its_own(volume):
    assert store.save_schedule(definition("plain"))["holidays"] is None
    assert store.get_schedule("plain")["holidays"] is None


def test_the_description_says_how_many_holidays_a_schedule_skips(volume):
    texts = {
        "none": store.describe(
            store.validate_definition(definition("a", skip_holidays=False, holidays=[NEW_YEAR]))
        ),
        "shared": store.describe(store.validate_definition(definition("b", skip_holidays=True))),
        "own": store.describe(
            store.validate_definition(definition("c", skip_holidays=True, holidays=[NEW_YEAR]))
        ),
        "two": store.describe(
            store.validate_definition(
                definition("d", skip_holidays=True, holidays=[NEW_YEAR, one_time("2027-03-01")])
            )
        ),
        "empty": store.describe(store.validate_definition(definition("e", skip_holidays=True, holidays=[]))),
    }
    assert "skipping" not in texts["none"]
    assert texts["shared"].endswith(", skipping holidays")
    assert texts["own"].endswith(", skipping 1 holiday")
    assert texts["two"].endswith(", skipping 2 holidays")
    assert texts["empty"].endswith(", skipping holidays (none listed)")


@pytest.mark.parametrize(
    ("holidays", "message"),
    [
        ("New Year", "holidays: Holidays must be a list"),
        ([{"name": "", "rule": NEW_YEAR["rule"]}], "holidays: A holiday needs a name"),
        ([{"name": "x", "rule": {"type": "fixed", "month": 13, "day": 1}}], "holidays: Month must be"),
        ([one_time("2027-13-01")], "holidays: "),
    ],
)
def test_bad_holidays_on_a_schedule_are_refused_and_nothing_is_written(volume, holidays, message):
    with pytest.raises(store.ScheduleError, match=message):
        store.save_schedule(definition("bad", skip_holidays=True, holidays=holidays))
    assert not (stored("schedules") or {}).get("schedules")


def test_a_hand_edited_schedule_with_bad_holidays_is_ignored_not_fatal(volume):
    from unit.calendarmanager.conftest import store_raw

    store_raw(
        "schedules",
        json.dumps(
            {
                "schedules": {
                    "good": {**definition("good"), "skip_holidays": True, "holidays": [NEW_YEAR]},
                    "broken": {**definition("broken"), "skip_holidays": True, "holidays": "oops"},
                }
            }
        ),
    )
    assert [s["name"] for s in store.list_schedules()] == ["good"]


# -- the database migration -----------------------------------------------------------------------------------------------


def _load(name: str):
    path = pathlib.Path(store.__file__).parents[1] / "migrations" / "versions" / name
    spec = importlib.util.spec_from_file_location(name[:-3], path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_migration_gives_schedules_that_skip_holidays_a_copy_of_the_shared_list():
    import sqlalchemy as sa
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    first = _load("0001_0_1_0_create_calendarmanager_tables.py")
    second = _load("0002_0_1_0_schedule_holidays.py")
    engine = sa.create_engine("sqlite://")
    with engine.begin() as connection:
        with Operations.context(MigrationContext.configure(connection)):
            first.upgrade()
        shared = [("New Year's Day", NEW_YEAR["rule"]), ("Closure", {"type": "date", "date": "2027-03-01"})]
        for position, (name, rule) in enumerate(shared):
            connection.execute(
                sa.text("INSERT INTO calendarmanager_holiday VALUES (:p, :n, :r)"),
                {"p": position, "n": name, "r": json.dumps(rule)},
            )
        for name, skip in (("skips", True), ("does_not", False)):
            connection.execute(
                sa.text(
                    "INSERT INTO calendarmanager_schedule (name, description, timezone, observe_dst, skip_holidays,"
                    " times, business_hours, rule, updated_at, updated_by) VALUES (:n, '', 'UTC', 1, :s, '[]', NULL,"
                    " '{}', '2026-12-01 00:00:00', 'me')"
                ),
                {"n": name, "s": skip},
            )
        with Operations.context(MigrationContext.configure(connection)):
            second.upgrade()
        rows = dict(connection.execute(sa.text("SELECT name, holidays FROM calendarmanager_schedule")).all())
        assert json.loads(rows["skips"]) == [{"name": n, "rule": r} for n, r in shared]
        assert json.loads(rows["does_not"]) == []
        with Operations.context(MigrationContext.configure(connection)):
            second.downgrade()
        columns = [c["name"] for c in sa.inspect(connection).get_columns("calendarmanager_schedule")]
        assert "holidays" not in columns

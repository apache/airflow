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
Schedules and holidays stored in the provider's tables of the Airflow metadata database, the default.

The rest of the suite runs every store test against both backends (the `volume` fixture); these tests cover what is
particular to the database: which backend is chosen, what the rows look like, the audit log, how often a process
re-reads them, and the processes where Airflow 3 blocks direct database access (Dag parsing, tasks), which read nothing.
"""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import textwrap

import pytest

from airflow.providers.calendarmanager.timetables import store
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable, upcoming_runs

from unit.calendarmanager.conftest import ct, store_raw, use_database

ROOT = pathlib.Path(__file__).resolve().parents[3]  # the provider's root folder
PACKAGE = ROOT / "src" / "airflow" / "providers" / "calendarmanager"
WEEKLY = {"name": "weekly", "timezone": "UTC", "times": ["08:00"], "rule": {"type": "weekly", "days": [0]}}
CHRISTMAS = {"name": "Christmas", "rule": {"type": "fixed", "month": 12, "day": 25}}


@pytest.fixture
def database(monkeypatch, request):
    use_database(monkeypatch, request)


def audit_events():
    """The Calendar Manager entries of Airflow's audit log, oldest first: (event, owner, details)."""
    from sqlalchemy import select

    from airflow.models.log import Log
    from airflow.utils.session import create_session

    with create_session() as session:
        rows = session.scalars(select(Log).where(Log.event.like("calendarmanager.%")).order_by(Log.id)).all()
        return [(row.event, row.owner, json.loads(row.extra)) for row in rows]


@pytest.fixture(autouse=True)
def _empty_audit_log():
    yield
    try:
        from sqlalchemy import delete

        from airflow.models.log import Log
        from airflow.utils.session import create_session

        with create_session() as session:
            session.execute(delete(Log).where(Log.event.like("calendarmanager.%")))
    except Exception:  # a test that never opened the database
        pass


# -- which backend ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({}, "database"),  # the default: nothing to mount
        (
            {"AIRFLOW__CALENDARMANAGER__DATA_DIR": "/shared"},
            "files",
        ),  # a shared directory was configured: keep using it
        (
            {"AIRFLOW__CALENDARMANAGER__DATA_DIR": "/shared", "AIRFLOW__CALENDARMANAGER__STORE": "database"},
            "database",
        ),
        ({"AIRFLOW__CALENDARMANAGER__STORE": "FILES"}, "files"),
    ],
)
def test_the_backend_is_the_database_unless_files_are_chosen(monkeypatch, env, expected):
    for name in ("AIRFLOW__CALENDARMANAGER__DATA_DIR", "AIRFLOW__CALENDARMANAGER__STORE"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    assert store.backend() == expected


def test_an_unknown_backend_is_refused_with_the_choices(monkeypatch):
    monkeypatch.setenv("AIRFLOW__CALENDARMANAGER__STORE", "git")
    with pytest.raises(store.ScheduleError, match="database, files"):
        store.backend()


# -- the tables -------------------------------------------------------------------------------------------------------


def test_saving_writes_rows_to_the_tables_and_no_file(database, tmp_path, monkeypatch):
    from sqlalchemy import select

    from airflow.providers.calendarmanager.models.tables import HolidayModel, ScheduleModel
    from airflow.utils.session import create_session

    monkeypatch.chdir(tmp_path)
    store.save_schedule({**WEEKLY, "description": "Mondays"}, user="test_user")
    store.save_holidays([CHRISTMAS], user="test_user")
    with create_session() as session:
        (schedule,) = session.scalars(select(ScheduleModel)).all()
        (holiday,) = session.scalars(select(HolidayModel)).all()
        assert (schedule.name, schedule.description, schedule.timezone) == ("weekly", "Mondays", "UTC")
        assert schedule.observe_dst is True
        assert schedule.skip_holidays is False
        assert json.loads(schedule.times) == ["08:00"]
        assert json.loads(schedule.rule)["type"] == "weekly"
        assert schedule.business_hours is None
        assert schedule.updated_by == "test_user"
        assert (holiday.position, holiday.name) == (0, "Christmas")
        assert json.loads(holiday.rule) == {"type": "fixed", "month": 12, "day": 25, "observance": "none"}
    assert list(tmp_path.iterdir()) == []
    assert not (PACKAGE / "data" / store.SCHEDULES_FILE).exists()


def test_a_saved_schedule_reads_back_with_who_and_when(database):
    saved = store.save_schedule(WEEKLY, user="test_user")
    (read,) = store.list_schedules()
    assert read == saved
    assert read["updated_by"] == "test_user"
    assert read["updated_at"].endswith("+00:00")


def test_holidays_keep_the_order_they_were_saved_in_and_are_replaced_as_a_whole(database):
    june = {"name": "June day", "rule": {"type": "fixed", "month": 6, "day": 1}}
    store.save_holidays([CHRISTMAS, june])
    assert [h["name"] for h in store.get_holidays()] == ["Christmas", "June day"]
    store.save_holidays([june])
    assert [h["name"] for h in store.get_holidays()] == ["June day"]
    store.save_holidays([])
    assert store.get_holidays() == []


def test_a_row_edited_by_hand_is_validated_on_read(database, caplog):
    store.save_schedule(WEEKLY)
    store_raw(
        "schedules",
        '{"schedules": {"weekly": {"timezone": "Mars/Base", "times": ["08:00"], "rule": {"type": "weekly", "days": [0]}}}}',
    )
    assert store.list_schedules() == []
    assert "Ignoring schedule 'weekly'" in caplog.text
    store.save_schedule(WEEKLY)  # the page can still save over a broken row
    assert [s["name"] for s in store.list_schedules()] == ["weekly"]


def test_a_process_rereads_the_database_at_most_every_refresh_interval(database, monkeypatch):
    from sqlalchemy import update

    from airflow.providers.calendarmanager.models.tables import ScheduleModel
    from airflow.utils.session import create_session

    monkeypatch.setenv("AIRFLOW__CALENDARMANAGER__REFRESH_SECONDS", "30")
    clock = [1000.0]
    monkeypatch.setattr(store.time, "monotonic", lambda: clock[0])
    store.save_schedule(WEEKLY)
    tt = NamedScheduleTimetable("weekly")
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0] == "2026-12-07T08:00:00+00:00"
    with create_session() as session:  # another API server edits it
        session.execute(update(ScheduleModel).values(times='["09:00"]'))
    clock[0] += 29
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0] == "2026-12-07T08:00:00+00:00"  # not re-read yet
    clock[0] += 2
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0] == "2026-12-07T09:00:00+00:00"  # re-read after 30 s
    store.save_schedule({**WEEKLY, "times": ["10:00"]})  # a save in this process is seen at once
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0] == "2026-12-07T10:00:00+00:00"


def test_reloading_reads_the_tables_again_at_once(database, monkeypatch):
    from sqlalchemy import update

    from airflow.providers.calendarmanager.models.tables import ScheduleModel
    from airflow.utils.session import create_session

    monkeypatch.setenv("AIRFLOW__CALENDARMANAGER__REFRESH_SECONDS", "3600")
    store.save_schedule(WEEKLY)
    assert store.list_schedules()[0]["times"] == ["08:00"]
    with create_session() as session:
        session.execute(update(ScheduleModel).values(times='["09:00"]'))
    assert store.list_schedules()[0]["times"] == ["08:00"]  # remembered
    store.reload()
    assert store.list_schedules()[0]["times"] == ["09:00"]  # the next read asks the database


def test_reading_inside_the_schedulers_transaction_leaves_its_session_alone(database):
    """
    The scheduler and the Dag processor evaluate timetables inside their own transaction on Airflow's thread-scoped
    session. The store must not commit or close that session: doing so detached the Dag processor's DagModel objects.
    """
    from sqlalchemy import select

    from airflow.models.log import Log
    from airflow.utils.session import create_session

    store.save_schedule(WEEKLY)
    store.save_holidays([CHRISTMAS])
    with create_session() as session:
        mine = Log(event="scheduler_work_in_progress")
        session.add(mine)
        session.flush()
        store._text_cache.clear()
        tt = NamedScheduleTimetable("weekly")
        assert tt.summary
        assert store.holiday_days(2026)
        assert upcoming_runs(tt, 2, start=ct(2026, 12, 1))
        assert mine in session
        assert session.is_active
        session.rollback()  # and still the caller's to decide: nothing the store did committed it
    with create_session() as session:
        assert session.scalars(select(Log).where(Log.event == "scheduler_work_in_progress")).first() is None


# -- the audit log ----------------------------------------------------------------------------------------------------


def test_every_change_is_written_to_airflows_audit_log(database):
    store.save_schedule(WEEKLY, user="alice")
    store.save_schedule({**WEEKLY, "times": ["09:00"]}, user="bob")
    store.save_holidays([CHRISTMAS], user="carol")
    store.delete_schedules(["weekly"], user="dave")
    events = audit_events()
    assert [(event, owner) for event, owner, _ in events] == [
        ("calendarmanager.save_schedule", "alice"),
        ("calendarmanager.save_schedule", "bob"),
        ("calendarmanager.save_holidays", "carol"),
        ("calendarmanager.delete_schedule", "dave"),
    ]
    assert events[1][2]["name"] == "weekly"
    assert events[1][2]["times"] == ["09:00"]  # the new definition is in the entry
    assert events[2][2]["holidays"][0]["name"] == "Christmas"
    assert events[3][2] == {"names": ["weekly"]}


def test_a_save_that_changes_nothing_writes_nothing_to_the_audit_log(database):
    store.save_holidays([CHRISTMAS], user="alice")
    store.save_holidays([CHRISTMAS], user="alice")
    store.save_holidays([], user="alice")
    store.save_holidays([], user="alice")
    assert [event for event, _, _ in audit_events()] == [
        "calendarmanager.save_holidays",
        "calendarmanager.save_holidays",
    ]


def test_a_refused_save_writes_nothing_to_the_audit_log(database):
    with pytest.raises(store.ScheduleError):
        store.save_schedule({**WEEKLY, "times": ["8am"]})
    with pytest.raises(store.ScheduleNotFound):
        store.delete_schedules(["missing"])
    assert audit_events() == []


# -- where Airflow blocks the ORM: Dag parsing and tasks --------------------------------------------------------------


def test_where_the_orm_is_blocked_nothing_is_read_and_writes_are_refused(database, monkeypatch):
    store.save_schedule(WEEKLY)
    from airflow import settings

    monkeypatch.setattr(settings, "SQL_ALCHEMY_CONN", "airflow-db-not-allowed:///")

    def no_session(*_args, **_kwargs):
        raise AssertionError("the blocked process must not open a database session")

    monkeypatch.setattr(store, "_own_session", no_session)
    store._text_cache.clear()
    assert store.orm_allowed() is False
    assert store.can_read() is False
    assert store.list_schedules() == []
    for name in ("weekly", "never_saved"):  # it cannot tell, so it accepts either
        tt = NamedScheduleTimetable(name)
        assert tt.serialize() == {"name": name}
    with pytest.raises(store.ScheduleError, match="only be changed from the Timetable designer page"):
        store.save_schedule(WEEKLY)


def test_after_airflows_own_orm_block_a_dag_file_still_builds_its_timetable(database, tmp_path):
    """
    A fresh process does what the Dag processor's parsing subprocess and a task do (Airflow's own block_orm_access):
    building the timetable of a Dag that names a saved schedule, and one that names a schedule that does not exist,
    works and reads nothing (covered end to end by the live tests in the workspace).
    """
    store.save_schedule(WEEKLY)
    script = tmp_path / "parse.py"
    script.write_text(
        textwrap.dedent("""
        from airflow.sdk.execution_time.supervisor import block_orm_access
        import airflow.settings
        block_orm_access()
        from airflow.providers.calendarmanager.timetables import store
        from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable
        try:
            from airflow.utils.session import create_session
            with create_session() as session:
                session.execute("select 1")
            print("orm reachable")
        except Exception as e:
            print("orm blocked:", type(e).__name__)
        print("allowed", store.orm_allowed())
        print(NamedScheduleTimetable("weekly").serialize())
        print(NamedScheduleTimetable("never_saved").serialize())
    """)
    )
    result = subprocess.run(
        [sys.executable, str(script)],
        env={**os.environ},
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert "orm blocked" in result.stdout, result.stdout + result.stderr[-1500:]
    assert "allowed False" in result.stdout, result.stdout + result.stderr[-1500:]
    assert "{'name': 'weekly'}" in result.stdout, result.stderr[-1500:]
    assert "{'name': 'never_saved'}" in result.stdout, result.stderr[-1500:]

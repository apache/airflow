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
Schedules and holidays stored in the Airflow metadata database (two Airflow Variables), the default.

The rest of the suite runs every store test against both backends (the `volume` fixture); these tests cover what is
particular to the database: which backend is chosen, what the Variables look like, how often a process re-reads them,
and the processes where Airflow 3 blocks direct database access (Dag parsing, tasks), which read through the Task SDK.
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


@pytest.fixture
def database(monkeypatch, request):
    use_database(monkeypatch, request)


def variable(key):
    from airflow.utils.session import create_session

    with create_session() as session:
        row = store._variable_row(session, key)
        return None if row is None else {"val": row.val, "description": row.description}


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


# -- the Variables ----------------------------------------------------------------------------------------------------


def test_saving_writes_two_airflow_variables_and_no_file(database, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    store.save_schedule(WEEKLY, user="test_user")
    store.save_holidays([{"name": "Christmas", "rule": {"type": "fixed", "month": 12, "day": 25}}])
    schedules = variable("timetable_designer_schedules")
    assert json.loads(schedules["val"])["schedules"]["weekly"]["updated_by"] == "test_user"
    assert (
        "Browse > Timetable designer" in schedules["description"]
    )  # says where to edit it, in Airflow's Variables list
    assert json.loads(variable("timetable_designer_holidays")["val"]) == {
        "holidays": [
            {"name": "Christmas", "rule": {"type": "fixed", "month": 12, "day": 25, "observance": "none"}}
        ]
    }
    assert list(tmp_path.iterdir()) == []
    assert not (PACKAGE / "data" / store.SCHEDULES_FILE).exists()


def test_an_edit_made_in_airflows_variables_page_is_validated_on_read(database, caplog):
    store.save_schedule(WEEKLY)
    store_raw(
        "schedules",
        '{"schedules": {"weekly": {"timezone": "Mars/Base", "times": ["08:00"], "rule": {"type": "weekly", "days": [0]}}}}',
    )
    assert store.list_schedules() == []
    assert "Ignoring schedule 'weekly'" in caplog.text
    store_raw("schedules", "not json")
    assert store.list_schedules() == []
    assert "is not valid JSON" in caplog.text
    store.save_schedule(WEEKLY)  # the page can still save over a broken value
    assert [s["name"] for s in store.list_schedules()] == ["weekly"]


def test_a_process_rereads_the_database_at_most_every_refresh_interval(database, monkeypatch):
    monkeypatch.setenv("AIRFLOW__CALENDARMANAGER__REFRESH_SECONDS", "30")
    clock = [1000.0]
    monkeypatch.setattr(store.time, "monotonic", lambda: clock[0])
    store.save_schedule(WEEKLY)
    tt = NamedScheduleTimetable("weekly")
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0] == "2026-12-07T08:00:00+00:00"
    other = json.loads(variable("timetable_designer_schedules")["val"])  # another API server edits it
    other["schedules"]["weekly"]["times"] = ["09:00"]
    from airflow.utils.session import create_session

    with create_session() as session:
        store._variable_row(session, "timetable_designer_schedules").set_val(json.dumps(other))
    clock[0] += 29
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0] == "2026-12-07T08:00:00+00:00"  # not re-read yet
    clock[0] += 2
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0] == "2026-12-07T09:00:00+00:00"  # re-read after 30 s
    store.save_schedule({**WEEKLY, "times": ["10:00"]})  # a save in this process is seen at once
    assert upcoming_runs(tt, 1, start=ct(2026, 12, 1))[0] == "2026-12-07T10:00:00+00:00"


def test_reading_inside_the_schedulers_transaction_leaves_its_session_alone(database):
    """
    The scheduler and the Dag processor evaluate timetables inside their own transaction on Airflow's thread-scoped
    session. The store must not commit or close that session: doing so detached the Dag processor's DagModel objects.
    """
    from airflow.models.variable import Variable
    from airflow.utils.session import create_session

    store.save_schedule(WEEKLY)
    store.save_holidays([{"name": "Christmas", "rule": {"type": "fixed", "month": 12, "day": 25}}])
    with create_session() as session:
        mine = Variable(key="scheduler_work_in_progress", val="x")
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
        assert store._variable_row(session, "scheduler_work_in_progress") is None


# -- where Airflow blocks the ORM: Dag parsing and tasks --------------------------------------------------------------


def test_where_the_orm_is_blocked_reads_go_through_the_task_sdk_and_writes_are_refused(database, monkeypatch):
    store.save_schedule(WEEKLY)
    saved = variable("timetable_designer_schedules")["val"]
    from airflow import settings

    asked = []

    def sdk_get(key, default=None):
        asked.append(key)
        return saved if key == "timetable_designer_schedules" else default

    import airflow.sdk

    monkeypatch.setattr(settings, "SQL_ALCHEMY_CONN", "airflow-db-not-allowed:///")
    monkeypatch.setattr(airflow.sdk.Variable, "get", staticmethod(sdk_get))
    monkeypatch.delenv(
        "AIRFLOW__CALENDARMANAGER__REFRESH_SECONDS"
    )  # the default interval, as in a real parse
    store._text_cache.clear()
    assert store.orm_allowed() is False
    tt = NamedScheduleTimetable("weekly")
    assert tt.summary.startswith("weekly: every Monday at 08:00 UTC")
    assert upcoming_runs(tt, 3, start=ct(2026, 12, 1))
    assert asked == ["timetable_designer_schedules"]  # one request to the supervisor for the whole parse
    with pytest.raises(store.ScheduleError, match="only be changed from the Timetable designer page"):
        store.save_schedule(WEEKLY)


def test_after_airflows_own_orm_block_a_dag_file_still_builds_its_timetable(database, tmp_path):
    """
    A fresh process does what the Dag processor's parsing subprocess and a task do (Airflow's own block_orm_access);
    the Task SDK call is answered by a stand-in for the supervisor, which is what the Dag processor or the execution
    API does in a real deployment (covered by tests/dags/test_database_live.py).
    """
    store.save_schedule(WEEKLY)
    script = tmp_path / "parse.py"
    script.write_text(
        textwrap.dedent("""
        import json, os, sys
        from airflow.sdk.execution_time.supervisor import block_orm_access
        import airflow.settings
        block_orm_access()
        import airflow.sdk
        answers = json.loads(os.environ["ANSWERS"])
        airflow.sdk.Variable.get = staticmethod(lambda key, default=None: answers.get(key, default))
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
        print(NamedScheduleTimetable("weekly").summary)
    """)
    )
    answers = {"timetable_designer_schedules": variable("timetable_designer_schedules")["val"]}
    result = subprocess.run(
        [sys.executable, str(script)],
        env={**os.environ, "ANSWERS": json.dumps(answers)},
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert "orm blocked" in result.stdout, result.stdout + result.stderr[-1500:]
    assert "allowed False" in result.stdout, result.stdout + result.stderr[-1500:]
    assert "weekly: every Monday at 08:00 UTC" in result.stdout, result.stderr[-1500:]

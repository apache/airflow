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
example_dags/timetable_designer_checks.py: one test Dag per timetable saved in the UI, and the check its task makes, plus
NamedScheduleTimetable.is_run_time, which that check uses.
"""

from __future__ import annotations

import pathlib
import shutil
from types import SimpleNamespace

import pendulum
import pytest

from airflow.providers.calendarmanager.timetables import store
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable

from unit.calendarmanager.airflow_compat import make_dagbag, serialization_round_trip
from unit.calendarmanager.conftest import use_database

ROOT = pathlib.Path(__file__).resolve().parents[3]  # the provider's root folder
PACKAGE = ROOT / "src" / "airflow" / "providers" / "calendarmanager"
DAG_FILE = PACKAGE / "example_dags" / "timetable_designer_checks.py"
CHICAGO = "America/Chicago"
# Only timetables no cron expression can express: a cron schedule would not test anything of this plugin.
WEEKLY = {"name": "mondays", "timezone": CHICAGO, "times": ["08:00"], "skip_holidays": True,  # every other Monday, holidays skipped
          "rule": {"type": "weekly", "days": [0], "week_interval": 2}}  # fmt: skip
HOURS = {"name": "office.hours", "timezone": "Europe/London", "observe_dst": False, "times": [],  # 09:00, 09:45, 10:30, 11:15, 12:00
         "business_hours": {"start": "09:00", "end": "12:00", "every_minutes": 45}, "rule": {"type": "weekly", "days": [0, 1, 2, 3, 4]}}  # fmt: skip


@pytest.fixture
def database(monkeypatch, request):
    use_database(monkeypatch, request)


@pytest.fixture
def dags_folder(tmp_path):
    folder = tmp_path / "dags"
    folder.mkdir()
    shutil.copy(DAG_FILE, folder)
    return folder


def ct(*args):
    return pendulum.datetime(*args, tz=CHICAGO)


# -- is_run_time --------------------------------------------------------------------------------------------------------


def test_is_run_time_accepts_only_the_timetables_times_on_its_days(database):
    store.save_schedule(WEEKLY)
    tt = NamedScheduleTimetable("mondays")
    assert tt.is_run_time(ct(2026, 11, 23, 8, 0))  # a Monday of an active week, 08:00 in Chicago
    assert tt.is_run_time(ct(2026, 11, 23, 8, 0).in_timezone("Asia/Tokyo"))  # the same instant, any zone
    assert not tt.is_run_time(ct(2026, 11, 30, 8, 0))  # the Monday in between: every other week
    assert tt.is_run_time(ct(2026, 12, 7, 8, 0))
    assert tt.is_run_time(ct(2027, 1, 4, 8, 0))
    assert not tt.is_run_time(ct(2026, 12, 28, 8, 0))
    assert not tt.is_run_time(ct(2026, 11, 23, 8, 1))
    assert not tt.is_run_time(ct(2026, 11, 24, 8, 0))  # Tuesday
    assert not tt.is_run_time(
        pendulum.datetime(2026, 11, 23, 8, 0, tz="UTC")
    )  # 08:00 UTC is not 08:00 in Chicago


def test_is_run_time_follows_holidays_business_hours_and_clock_changes(database):
    store.save_schedule({**WEEKLY, "name": "skips"})
    store.save_schedule(HOURS)
    store.save_schedule(
        {
            **WEEKLY,
            "name": "early",
            "times": ["02:30"],
            "rule": {"type": "weekly", "days": [6], "week_interval": 2},
        }
    )
    store.save_holidays([{"name": "Closed", "rule": {"type": "date", "date": "2026-11-23"}}])
    assert not NamedScheduleTimetable("skips").is_run_time(ct(2026, 11, 23, 8, 0))  # a holiday
    assert NamedScheduleTimetable("skips").is_run_time(ct(2026, 12, 7, 8, 0))
    hours = NamedScheduleTimetable(
        "office.hours"
    )  # standard time all year: 09:00 in London is 09:00 UTC in summer too
    times = [(9, 0), (9, 45), (10, 30), (11, 15), (12, 0), (9, 30), (10, 0), (12, 45)]
    assert [hours.is_run_time(pendulum.datetime(2026, 7, 6, h, m, tz="UTC")) for h, m in times] == [
        True
    ] * 5 + [False] * 3
    # every other Sunday at 02:30: on 8 March 2026 that time does not exist in Chicago (clocks go forward), so the run
    # is at 03:30 CDT, 08:30 UTC
    assert NamedScheduleTimetable("early").is_run_time(pendulum.datetime(2026, 3, 8, 8, 30, tz="UTC"))


def test_is_run_time_is_false_for_a_deleted_timetable(database):
    store.save_schedule(WEEKLY)
    tt = NamedScheduleTimetable("mondays")
    store.delete_schedule("mondays")
    assert not tt.is_run_time(ct(2026, 11, 23, 8, 0))


# -- the Dag file ---------------------------------------------------------------------------------------------------------


def test_there_is_one_paused_test_dag_per_saved_timetable(database, dags_folder):
    store.save_schedule(WEEKLY)
    store.save_schedule(HOURS)
    bag = make_dagbag(dags_folder)
    assert bag.import_errors == {}
    assert sorted(bag.dag_ids) == ["ttd_test__mondays", "ttd_test__office.hours"]
    dag = bag.get_dag("ttd_test__mondays")
    assert isinstance(dag.timetable, NamedScheduleTimetable)
    assert dag.timetable.serialize() == {"name": "mondays"}
    assert dag.is_paused_upon_creation is True
    assert dag.catchup is False
    assert "timetable-designer" in dag.tags
    assert dag.description.startswith("Tests the timetable mondays: every Monday of every 2 weeks at 08:00")
    assert [t.task_id for t in dag.tasks] == ["check_run"]
    restored = serialization_round_trip(dag)  # what the scheduler gets
    assert restored.timetable.summary.startswith("mondays: every Monday of every 2 weeks at 08:00")


def test_no_timetables_no_dags_and_no_import_error(database, dags_folder):
    bag = make_dagbag(dags_folder)
    assert bag.import_errors == {}
    assert bag.dag_ids == []


def test_an_unreadable_store_defines_no_dags_instead_of_failing_to_import(database, dags_folder, monkeypatch):
    def broken():
        raise RuntimeError("metadata database unavailable")

    monkeypatch.setattr(store, "list_schedules", broken)
    bag = make_dagbag(dags_folder)
    assert bag.import_errors == {}
    assert bag.dag_ids == []


# -- the check the task makes ---------------------------------------------------------------------------------------------


@pytest.fixture
def check(database, dags_folder):
    store.save_schedule(WEEKLY)
    task = make_dagbag(dags_folder).get_dag("ttd_test__mondays").get_task("check_run")

    def run(run_after, run_type="scheduled", interval_end="same"):
        dag_run = SimpleNamespace(
            run_after=run_after,
            run_type=run_type,
            data_interval_end=run_after if interval_end == "same" else interval_end,
        )
        return task.python_callable(timetable_name="mondays", dag_run=dag_run)

    return run


def test_a_scheduled_run_at_a_run_time_passes_and_reports_the_local_time(check):
    result = check(pendulum.datetime(2026, 11, 23, 14, 0, tz="UTC"))  # 08:00 CST
    assert result["checked"] is True
    assert result["run_after_local"] == "2026-11-23T08:00:00-06:00"
    assert result["utc_offset"] == "-0600"
    assert (
        check(pendulum.datetime(2026, 7, 6, 13, 0, tz="UTC"))["utc_offset"] == "-0500"
    )  # 08:00 CDT in summer
    with pytest.raises(AssertionError, match="is not a run time"):
        check(pendulum.datetime(2026, 11, 30, 14, 0, tz="UTC"))  # 08:00 on a Monday of the week in between


def test_a_scheduled_run_off_the_timetable_fails(check):
    with pytest.raises(AssertionError, match="is not a run time of mondays"):
        check(pendulum.datetime(2026, 11, 23, 15, 0, tz="UTC"))  # 09:00 CST
    with pytest.raises(AssertionError, match="data interval ends at"):
        check(
            pendulum.datetime(2026, 11, 23, 14, 0, tz="UTC"),
            interval_end=pendulum.datetime(2026, 11, 23, 13, 0, tz="UTC"),
        )


def test_a_manual_run_is_only_logged(check):
    result = check(pendulum.datetime(2026, 11, 24, 10, 17, tz="UTC"), run_type="manual", interval_end=None)
    assert result["checked"] is False
    assert result["run_type"] == "manual"


def test_a_run_of_a_deleted_timetable_fails_saying_so(check):
    store.delete_schedule("mondays")
    with pytest.raises(ValueError, match="not saved any more"):
        check(pendulum.datetime(2026, 11, 23, 14, 0, tz="UTC"))

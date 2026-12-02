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
from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
import tempfile

# Inside apache/airflow, Airflow's shared test helpers (tests_common) configure Airflow and create the metadata
# database. Standalone, every test run gets its own throwaway Airflow home and metadata database, set before Airflow
# is imported: tests never touch a real installation's database.
UNDER_AIRFLOW_TESTS = importlib.util.find_spec("tests_common") is not None
if not UNDER_AIRFLOW_TESTS:
    os.environ["AIRFLOW_HOME"] = tempfile.mkdtemp(prefix="ttd-airflow-home-")
    os.environ.pop("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", None)
    # The plugin is registered as in a deployment: by the installed provider (its entry points), not a plugins folder.
    os.environ["AIRFLOW__CORE__PLUGINS_FOLDER"] = tempfile.mkdtemp(prefix="ttd-empty-plugins-")
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
for _name in (
    "AIRFLOW__CALENDARMANAGER__STORE",
    "AIRFLOW__CALENDARMANAGER__DATA_DIR",
    "AIRFLOW__CALENDARMANAGER__REFRESH_SECONDS",
):
    os.environ.pop(_name, None)

import itertools  # noqa: E402
import json  # noqa: E402
import pathlib  # noqa: E402

import pendulum  # noqa: E402
import pytest  # noqa: E402

from airflow.timetables.base import DataInterval, TimeRestriction  # noqa: E402

CT = pendulum.timezone("America/Chicago")
UTC = pendulum.timezone("UTC")


@pytest.fixture
def holidays_file(tmp_path: pathlib.Path) -> str:
    """Holidays JSON with a couple of dates for the Dag id used in the tests."""
    path = tmp_path / "holidays.json"
    path.write_text(json.dumps({"test_dag": {"2026": ["2026-11-02", "2026-01-02"]}}))
    return str(path)


# -- where the page's schedules and holidays are stored ---------------------------------------------------------------


def pytest_collection_modifyitems(items):
    """Tests that use the metadata database are marked as Airflow's db_test, so its test runner keeps them apart."""
    for item in items:
        if "airflow_db" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.db_test)


@pytest.fixture(scope="session")
def airflow_db() -> str:
    """A migrated metadata database for this run (created by Airflow's test helpers inside apache/airflow)."""
    if UNDER_AIRFLOW_TESTS:
        return os.environ.get("AIRFLOW_HOME", "")
    done = subprocess.run(
        [sys.executable, "-m", "airflow", "db", "migrate"], capture_output=True, text=True, check=False
    )
    assert done.returncode == 0, done.stderr[-2000:]
    return os.environ["AIRFLOW_HOME"]


def _forget_cached():
    from airflow.providers.calendarmanager.timetables import store

    store._cache.clear()
    store._text_cache.clear()


def _delete_variables():
    from sqlalchemy import delete

    from airflow.models.variable import Variable
    from airflow.providers.calendarmanager.timetables import store
    from airflow.utils.session import create_session

    with create_session() as session:
        session.execute(delete(Variable).where(Variable.key.in_(list(store.VARIABLES.values()))))


def use_database(monkeypatch, request) -> None:
    request.getfixturevalue("airflow_db")
    monkeypatch.delenv("AIRFLOW__CALENDARMANAGER__DATA_DIR", raising=False)
    monkeypatch.setenv("AIRFLOW__CALENDARMANAGER__STORE", "database")
    monkeypatch.setenv(
        "AIRFLOW__CALENDARMANAGER__REFRESH_SECONDS", "0"
    )  # tests change the Variables and read them back at once
    _delete_variables()
    _forget_cached()


@pytest.fixture(params=["files", "database"])
def volume(request, tmp_path, monkeypatch) -> pathlib.Path:
    """
    An empty store (nothing saved, no holidays), once in files in a private data directory and once in the Airflow
    database. The directory exists either way, so a test can check that nothing was written outside it.
    """
    path = tmp_path / "volume"
    path.mkdir()
    if request.param == "files":
        monkeypatch.delenv("AIRFLOW__CALENDARMANAGER__STORE", raising=False)
        monkeypatch.setenv("AIRFLOW__CALENDARMANAGER__DATA_DIR", str(path))
        _forget_cached()
    else:
        use_database(monkeypatch, request)
    return path


def stored(kind: str):
    """The saved document ('schedules' or 'holidays') exactly as stored, or None when nothing was ever saved."""
    from airflow.providers.calendarmanager.timetables import store

    if store.backend() == "files":
        path = pathlib.Path(getattr(store, f"{kind}_path")())
        return json.loads(path.read_text()) if path.exists() else None
    text = store._variable_text(store.VARIABLES[kind])
    return None if text is None else json.loads(text)


def store_raw(kind: str, text: str) -> None:
    """Replace the stored document with `text` behind the page's back (a hand edit, or an edit in Airflow's UI)."""
    from airflow.models.variable import Variable
    from airflow.providers.calendarmanager.timetables import store
    from airflow.utils.session import create_session

    if store.backend() == "files":
        path = pathlib.Path(getattr(store, f"{kind}_path")())
        path.write_text(text)
        later = os.stat(path).st_mtime_ns + 5_000_000_000  # a new modification time even on a coarse clock
        os.utime(path, ns=(later, later))
        return
    key = store.VARIABLES[kind]
    with create_session() as session:
        row = store._variable_row(session, key)
        if row is None:
            session.add(Variable(key=key, val=text))
        else:
            row.set_val(text)
    _forget_cached()


# -- intervals ----------------------------------------------------------------------------------------------------------


def ct(*args) -> pendulum.DateTime:
    return pendulum.datetime(*args, tz=CT)


def run_catchup(timetable, start: pendulum.DateTime, n: int) -> list[DataInterval]:
    """The first `n` intervals a catchup=True Dag gets from `start`, fed back like the scheduler does."""
    restriction = TimeRestriction(earliest=start, latest=None, catchup=True)
    last, out = None, []
    for _ in range(n):
        info = timetable.next_dagrun_info(last_automated_data_interval=last, restriction=restriction)
        out.append(info.data_interval)
        last = info.data_interval
    return out


def assert_contiguous_and_increasing(intervals: list[DataInterval]):
    for a, b in itertools.pairwise(intervals):
        assert a.end == b.start, "intervals must be contiguous"
        assert b.end > b.start, "no zero-length or negative interval"
    assert len({i.end for i in intervals}) == len(intervals), "no duplicated run"

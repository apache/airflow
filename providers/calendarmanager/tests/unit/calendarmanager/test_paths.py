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
Every file location comes from the plugin's own `__file__` (paths.py) or AIRFLOW__CALENDARMANAGER__DATA_DIR, never from the working
directory, AIRFLOW_HOME or a hardcoded /usr/local/airflow: with Airflow 3's Dag versioning the Dags folder can be anywhere,
and the scheduler, Dag processor and API server are separate processes that need not share a working directory.
"""

from __future__ import annotations

import ast
import json
import os
import pathlib
import re
import subprocess
import sys

import pytest
from pendulum import Time

from airflow.providers.calendarmanager.timetables import (
    BusinessDayTimetable,
    ValidDayTimetable,
    WeekDayTimetable,
    paths,
)

ROOT = pathlib.Path(__file__).resolve().parents[3]  # the provider's root folder
PACKAGE = ROOT / "src" / "airflow" / "providers" / "calendarmanager"
BANNED_NAMES = {"getcwd", "cwd", "chdir"}
BANNED_TEXT = re.compile(r"AIRFLOW_HOME|/usr/local/airflow|(^|[\s'\"(])include/")


def banned(path: pathlib.Path):
    tree = ast.parse(path.read_text())
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
        and node.body and isinstance(node.body[0], ast.Expr) and isinstance(node.body[0].value, ast.Constant)
    }  # fmt: skip
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Attribute)
            and node.attr in BANNED_NAMES
            or isinstance(node, ast.Name)
            and node.id in BANNED_NAMES
        ):
            yield node.lineno
        if (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docstrings
            and BANNED_TEXT.search(node.value)
        ):
            yield node.lineno


@pytest.mark.parametrize(
    "path",
    sorted(p for p in PACKAGE.rglob("*.py") if "node_modules" not in p.parts),
    ids=lambda p: str(p.relative_to(ROOT)),
)
def test_no_working_directory_airflow_home_or_hardcoded_dags_paths(path):
    assert list(banned(path)) == []


def test_the_scanner_catches_what_it_should(tmp_path):
    bad = tmp_path / "bad.py"
    bad.write_text(
        '"""include/ in a docstring is fine"""\nimport os\na = os.getcwd()\nb = open("/usr/local/airflow/dags/x")\nc = os.environ["AIRFLOW_HOME"]\n'
    )
    assert sorted(banned(bad)) == [3, 4, 5]


def test_serialized_timetables_store_a_file_name_not_a_path_of_this_machine():
    for tt in (
        WeekDayTimetable(dag_id="x", days_of_the_week=[0], times=[Time(8, 0)]),
        ValidDayTimetable(dag_id="x", valid_indices=[10], time=Time(8, 0)),
        BusinessDayTimetable(dag_id="x", business_days_index=[4], hour=8),
    ):
        assert tt.serialize()["holidays_filepath"] == "holidays.json"


def test_an_explicit_absolute_holidays_file_is_kept_as_chosen(tmp_path):
    f = tmp_path / "mine.json"
    f.write_text(json.dumps({"x": {}}))
    assert BusinessDayTimetable(
        dag_id="x", business_days_index=[1], hour=8, holidays_filepath=str(f), check_holiday=True
    ).serialize()["holidays_filepath"] == str(f)


def test_the_data_directory_comes_from_the_environment_or_is_the_bundled_one(monkeypatch, tmp_path):
    monkeypatch.delenv("AIRFLOW__CALENDARMANAGER__DATA_DIR", raising=False)
    assert paths.scheduling_dir() == PACKAGE / "data"
    monkeypatch.setenv("AIRFLOW__CALENDARMANAGER__DATA_DIR", str(tmp_path))
    assert paths.scheduling_dir() == tmp_path


CHILD = """
import json
from pendulum import Time
from airflow.providers.calendarmanager.timetables import WeekDayTimetable, BusinessDayTimetable, ValidDayTimetable
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable, upcoming_runs
made = [
    WeekDayTimetable(dag_id="x", days_of_the_week=[0], times=[Time(8, 0)], timezone="Europe/Berlin"),
    ValidDayTimetable(dag_id="x", valid_indices=[10], time=Time(8, 0)),
    BusinessDayTimetable(dag_id="x", business_days_index=[4], hour=8, observe_dst=False, timezone="America/Chicago"),
    NamedScheduleTimetable("saved"),
]
for tt in made:
    type(tt).deserialize(json.loads(json.dumps(tt.serialize())))
print("OK", upcoming_runs(made[-1], 1)[0][11:])
"""


def test_everything_builds_and_reloads_from_an_unrelated_working_directory_on_a_volume_mounted_anywhere(
    tmp_path,
):
    volume = tmp_path / "some" / "volume"
    volume.mkdir(parents=True)
    (volume / "custom_schedules.json").write_text(
        json.dumps(
            {
                "schedules": {
                    "saved": {
                        "timezone": "UTC",
                        "times": ["06:15"],
                        "rule": {"type": "weekly", "days": [0, 1, 2, 3, 4, 5, 6]},
                    }
                }
            }
        )
    )
    cwd = tmp_path / "elsewhere"
    cwd.mkdir()
    env = {**os.environ, "AIRFLOW__CALENDARMANAGER__DATA_DIR": str(volume)}
    result = subprocess.run(
        [sys.executable, "-c", CHILD], cwd=cwd, env=env, capture_output=True, text=True, check=False
    )
    assert "OK 06:15:00+00:00" in result.stdout, result.stderr[-800:]

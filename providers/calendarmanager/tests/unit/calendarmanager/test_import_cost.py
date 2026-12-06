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
What importing the plugin costs where it matters:

* a Dag file imports `airflow.providers.calendarmanager.timetables.named_schedule` on every parse and in every task: that loads the timetable
  code only, never the designer page (FastAPI) or pandas;
* every Airflow component loads the plugin through the installed provider: Airflow registers it once (it is declared
  both in provider.yaml and as an `airflow.plugins` entry point), and the page is built only when the API server asks
  for it.

Each check runs in a fresh interpreter, as a new process would.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

HEAVY = [
    "airflow.providers.calendarmanager.plugins.designer",
    "airflow.providers.calendarmanager.plugins.designer.api",
    "airflow.providers.calendarmanager.timetables.businessday",
    "pandas",
]


def fresh(code: str, **env) -> dict:
    """Run `code` in a new interpreter; it prints one JSON line, which is returned."""
    result = subprocess.run(
        [sys.executable, "-c", code],
        env={**os.environ, **env},
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    assert result.returncode == 0, result.stderr[-2500:]
    return json.loads(result.stdout.strip().splitlines()[-1])


def test_a_dag_file_import_loads_only_the_timetable_code():
    out = fresh(
        "import json, sys\n"
        "from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable\n"
        "from airflow.providers.calendarmanager.timetables.weekday import WeekDayTimetable\n"
        f"print(json.dumps({{m: m in sys.modules for m in {HEAVY!r}}}))\n"
    )
    assert out == {m: False for m in HEAVY}


def test_the_package_still_exports_the_timetables_and_loads_each_only_when_asked():
    out = fresh(
        "import json, sys\nimport airflow.providers.calendarmanager.timetables as t\n"
        "before = 'airflow.providers.calendarmanager.timetables.businessday' in sys.modules\n"
        "names = [t.WeekDayTimetable.__name__, t.ValidDayTimetable.__name__, t.NamedScheduleTimetable.__name__]\n"
        "middle = 'airflow.providers.calendarmanager.timetables.businessday' in sys.modules\n"
        "names.append(t.BusinessDayTimetable.__name__)\n"
        "try:\n    t.Nope\n    missing = False\nexcept AttributeError:\n    missing = True\n"
        "print(json.dumps({'before': before, 'middle': middle, 'names': names, 'missing': missing,"
        " 'after': 'airflow.providers.calendarmanager.timetables.businessday' in sys.modules}))\n"
    )
    assert out == {
        "before": False, "middle": False, "after": True, "missing": True,
        "names": ["WeekDayTimetable", "ValidDayTimetable", "NamedScheduleTimetable", "BusinessDayTimetable"],
    }  # fmt: skip


LOAD = """
import json, sys
from airflow import plugins_manager as pm
pm.ensure_plugins_loaded()
plugins = getattr(pm, "plugins", None)
if plugins is None:
    got = pm._get_plugins()
    plugins = got[0] if isinstance(got, tuple) else got
errors = pm.import_errors if hasattr(pm, "import_errors") else pm.get_import_errors()
mine = [p for p in plugins if p.name == "Timetable designer"]
built_before = "airflow.providers.calendarmanager.plugins.designer" in sys.modules
apps = [a["url_prefix"] for a in mine[0].fastapi_apps] if mine else []
print(json.dumps({
    "count": len(mine),
    "source": str(getattr(mine[0], "source", "")) if mine else "",
    "errors": {k: v for k, v in errors.items()},
    "timetables": sorted(t.__name__ for t in mine[0].timetables) if mine else [],
    "built_before_asked": built_before,
    "apps": apps,
    "stray_modules": sorted(m for m in ("store", "api", "zones", "paths", "holidays", "weekday", "named_schedule", "__init__") if m in sys.modules),
}))
"""


@pytest.fixture
def airflow_env(tmp_path):
    return {
        "AIRFLOW_HOME": str(tmp_path / "home"),
        "AIRFLOW__CORE__PLUGINS_FOLDER": str(
            tmp_path / "plugins"
        ),  # empty: the provider registers the plugin
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
    }


def test_airflow_loads_the_plugin_once_from_the_installed_provider(airflow_env):
    out = fresh(LOAD, **airflow_env)
    assert out["count"] == 1, out
    assert out["errors"] == {}, out
    assert out["timetables"] == [
        "BusinessDayTimetable",
        "NamedScheduleTimetable",
        "ValidDayTimetable",
        "WeekDayTimetable",
    ]
    assert out["stray_modules"] == []  # no module of the package is run a second time as a top-level module
    assert out["built_before_asked"] is False  # a scheduler or worker never builds the page
    assert out["apps"] == ["/timetable-designer"]  # the API server gets it when it asks

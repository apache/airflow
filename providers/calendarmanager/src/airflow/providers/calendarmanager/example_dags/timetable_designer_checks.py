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
A test Dag for every timetable saved on the Timetable designer page (Browse > Timetable designer).

Each Dag, `ttd_test__<timetable name>`, is scheduled by that timetable (`NamedScheduleTimetable`), exactly as a real
Dag would use it. Its one task checks the run it belongs to against the timetable:

* a scheduled run must be at one of the timetable's run times, on one of its run days, in its time zone (with holidays
  skipped when the timetable skips them), and its data interval must end at that time; the task fails otherwise;
* every run logs its time in the timetable's zone with the UTC offset, so daylight saving changes are visible;
* a manual run (Trigger) only logs: it is not scheduled by the timetable.

Copy this file into the Dags folder to use it. Create, edit or delete a timetable in the UI and its test Dag appears, changes or disappears at the next Dag parse:
nothing to deploy. New test Dags start paused; unpause one to let the scheduler run it.

The list of timetables is read once per parse of this file (one Airflow Variable read). If it cannot be read, the file
defines no Dags rather than failing to import.
"""

from __future__ import annotations

import logging

import pendulum

from airflow.providers.calendarmanager.timetables import store
from airflow.providers.calendarmanager.timetables.named_schedule import NamedScheduleTimetable
from airflow.sdk import DAG, task

log = logging.getLogger(__name__)
DAG_ID_PREFIX = "ttd_test__"


def saved_timetables() -> list[dict]:
    try:
        return store.list_schedules()
    except Exception:  # never break parsing: no list, no test Dags
        log.warning(
            "Could not read the saved timetables; no test Dags are defined this parse.", exc_info=True
        )
        return []


for timetable in saved_timetables():
    name = timetable["name"]
    with DAG(
        dag_id=f"{DAG_ID_PREFIX}{name}",
        schedule=NamedScheduleTimetable(name),
        start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=True,
        tags=["example", "timetable-designer"],
        description=f"Tests the timetable {name}: {store.describe(timetable)}",
        doc_md=__doc__,
    ) as dag:

        @task(multiple_outputs=False)  # one XCom (return_value), not one per key of the dict
        def check_run(timetable_name: str, dag_run=None) -> dict:
            """Check this run against the timetable it was scheduled by (see the module docstring)."""
            tt = NamedScheduleTimetable(timetable_name, validate=False)
            if tt._refresh() is None:
                raise ValueError(
                    f"The timetable {timetable_name!r} is not saved any more (deleted on the Timetable designer page)."
                )
            run_after = pendulum.instance(dag_run.run_after)
            local = run_after.in_timezone(tt._timezone)
            result = {
                "timetable": tt.summary,
                "run_type": str(getattr(dag_run.run_type, "value", dag_run.run_type)),
                "run_after_local": local.isoformat(),
                "utc_offset": local.strftime("%z"),
            }
            log.info("Run of %s at %s (UTC%s)", tt.summary, local.isoformat(), local.strftime("%z"))
            if result["run_type"] != "scheduled":
                log.info("A %s run is not scheduled by the timetable: nothing to check.", result["run_type"])
                return {**result, "checked": False}
            if not tt.is_run_time(run_after):
                raise AssertionError(
                    f"Scheduled run at {local.isoformat()} is not a run time of {tt.summary}. "
                    "(If the timetable was edited after this run was scheduled, the check uses the edited version.)"
                )
            interval_end = dag_run.data_interval_end
            if interval_end is not None and pendulum.instance(interval_end) != run_after:
                raise AssertionError(
                    f"The data interval ends at {interval_end}, not at the run time {run_after}."
                )
            log.info("OK: %s is a run time of the timetable.", local.isoformat())
            return {**result, "checked": True}

        check_run(timetable_name=name)

    globals()[dag.dag_id] = dag

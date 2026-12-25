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
Basic example Dag for Tailwind's planned turbine maintenance.

The crew needs a notice on three approved dates a year. Enable the example
Dags for scheduled notices, or trigger this Dag by hand to preview one in
the task log. No external services or connections are needed.
"""

from __future__ import annotations

import logging

import pendulum

from airflow.example_dags.plugins.maintenance import MaintenanceTimetable
from airflow.sdk import dag, get_current_context, task

log = logging.getLogger(__name__)

DAG_DOC_MD = """
### Tailwind maintenance timetable

- **Problem:** Notify the turbine crew only on approved maintenance dates.
- **Level:** basic
- **Concept:** [Custom timetables](https://airflow.apache.org/docs/apache-airflow/stable/howto/timetable.html)

Tailwind inspects turbines on February 12, May 7 and October 21 at 06:00 UTC
every year. The timetable skips missed dates and starts again in February
after the October inspection.

Trigger the Dag manually and open **Notify the maintenance crew** to preview
a notice in the task log. A preview leaves the next scheduled notice in place.
"""


# [START maintenance_dag]
@dag(
    dag_id="example_maintenance_timetable",
    dag_display_name="Tailwind turbine maintenance",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=MaintenanceTimetable(),
    catchup=False,
    tags=["example", "basic", "maintenance", "timetable"],
    doc_md=DAG_DOC_MD,
)
def maintenance_timetable() -> None:
    """Log a crew notice for each maintenance window."""

    @task(
        task_display_name="Notify the maintenance crew",
        doc_md="Log the planned inspection time. Manual runs preview the notice without sending it.",
    )
    def notify_crew() -> None:
        """Use the scheduled time even when the task starts late."""
        run = get_current_context()["dag_run"]
        label = "Preview" if run.run_type == "manual" else "Maintenance"
        log.info("%s: inspect Tailwind turbines at %s", label, run.run_after.isoformat())

    notify_crew()


maintenance_timetable()
# [END maintenance_dag]

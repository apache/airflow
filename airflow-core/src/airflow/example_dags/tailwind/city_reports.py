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
Tutorial example Dag: Tailwind city reports.

Step 6 of the Tailwind walk-through. It discovers the cities in the hourly
turbine readings, writes one plain-text report per city, and combines the
results into an overview.

It shows dynamic task mapping: one mapped task per city (fan out), followed by
a single task that collects their results (fan in). Trigger the Dag by hand to
try it. The readings come from a small generator in this file, so the Dag
parses and runs without any setup.
"""

from __future__ import annotations

import logging
import os
import random
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

import pendulum

from airflow.sdk import dag, task

log = logging.getLogger(__name__)

DAG_DOC_MD = """
### City reports

- **Problem:** Build one report per group, however many there are.
- **Level:** basic
- **Concept:** dynamic task mapping
- **Walk-through:** step 6

**Storyline**

Tailwind runs wind turbines in several cities and writes a report for each city.
The cities come from the readings themselves, so a new city gets its own report
without changing the Dag.

1. `fetch_readings` gets the readings for the hour before this run's time.
2. `group_readings_by_city` finds the cities in those readings and groups them.
3. `write_city_report` runs once per city, writes that city's plain-text report
   and returns a short summary. The UI shows the city name for each mapped task.
4. `build_overview` logs an overview built only from the returned summaries.

Reports are written to `$AIRFLOW_HOME/tailwind/city_reports/<hour>/` (or under
`~/airflow` if `AIRFLOW_HOME` is not set) on the worker that runs the task.
Rerunning the same hour overwrites its reports. The overview doesn't read these
files, so it works even when the tasks run on different workers. A run started
by hand may have no logical date, so the Dag falls back to the time it was
triggered.

**When to use this example**

- Running the same task for every item, when the items are known only at run time.
- Combining the results of many parallel tasks into one.
"""

TURBINES = {
    "wt-01": "Seattle",
    "wt-02": "Seattle",
    "wt-03": "Portland",
    "wt-04": "Portland",
    "wt-05": "Vancouver",
    "wt-06": "Vancouver",
}


def fetch_from_vendor(hour: datetime) -> list[dict]:
    """Stand in for the turbine vendor's service: the same hour always returns the same readings."""
    hour = hour.astimezone(UTC)
    readings = []
    for turbine_id, city in TURBINES.items():
        rng = random.Random(f"{turbine_id}-{hour.isoformat()}")
        readings.append(
            {
                "turbine_id": turbine_id,
                "city": city,
                "hour": hour.isoformat(),
                "power_kw": round(rng.uniform(0, 3000), 1),
            }
        )
    return readings


# [START example_city_reports]
@dag(
    dag_id="example_city_reports",
    dag_display_name="City reports",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example", "tutorial", "basic", "city-reporting", "dynamic-task-mapping"],
    doc_md=DAG_DOC_MD,
)
def city_reports():
    """Tutorial Dag: write one report per city and combine the summaries into an overview."""

    @task
    def fetch_readings(dag_run=None) -> list[dict]:
        """Fetch the readings for the hour before this run's time."""
        run_time = (dag_run.logical_date or dag_run.run_after).astimezone(UTC)
        hour_end = run_time.replace(minute=0, second=0, microsecond=0)
        return fetch_from_vendor(hour_end - timedelta(hours=1))

    @task
    def group_readings_by_city(readings: list[dict]) -> list[dict]:
        """Find the cities in the readings and group the readings by city."""
        groups: dict[str, list[dict]] = defaultdict(list)
        for reading in readings:
            groups[reading["city"]].append(reading)
        return [{"city": city, "readings": groups[city]} for city in sorted(groups)]

    @task(map_index_template="{{ city_group['city'] }}", multiple_outputs=False)
    def write_city_report(city_group: dict) -> dict:
        """Write one plain-text report for a city and return a short summary."""
        city = city_group["city"]
        city_readings = city_group["readings"]

        hour = datetime.fromisoformat(city_readings[0]["hour"])
        total_power_kw = round(sum(reading["power_kw"] for reading in city_readings), 1)
        lines = [f"Wind turbine report for {city}", f"Hour (UTC): {hour.isoformat()}", ""]
        for reading in city_readings:
            lines.append(f"{reading['turbine_id']}: {reading['power_kw']:.1f} kW")
        lines.extend(["", f"Total: {total_power_kw:.1f} kW", ""])

        airflow_home = Path(os.environ.get("AIRFLOW_HOME") or "~/airflow").expanduser()
        report_dir = airflow_home / "tailwind" / "city_reports" / hour.strftime("%Y%m%dT%H%M%SZ")
        report_dir.mkdir(parents=True, exist_ok=True)
        # Encode the city name so that it is always a single, safe file name.
        report_path = report_dir / f"{quote(city, safe='')}.txt"
        report_path.write_text("\n".join(lines), encoding="utf-8")
        log.info("Wrote report for %s to %s", city, report_path)

        return {
            "city": city,
            "turbine_count": len(city_readings),
            "total_power_kw": total_power_kw,
        }

    @task(multiple_outputs=False)
    def build_overview(summaries: list[dict]) -> dict:
        """Build an overview from the mapped tasks' results without reading the report files."""
        by_city = sorted(summaries, key=lambda summary: summary["city"])
        power_by_city = {summary["city"]: summary["total_power_kw"] for summary in by_city}
        total_power_kw = round(sum(power_by_city.values()), 1)
        for summary in by_city:
            log.info(
                "%s: %d turbines, %.1f kW",
                summary["city"],
                summary["turbine_count"],
                summary["total_power_kw"],
            )
        log.info("Overview: %d cities, %.1f kW", len(by_city), total_power_kw)
        return {"cities": power_by_city, "total_power_kw": total_power_kw}

    city_groups = group_readings_by_city(fetch_readings())
    summaries = write_city_report.expand(city_group=city_groups)
    build_overview(summaries)


city_reports()
# [END example_city_reports]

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
Tutorial example Dag: Tailwind readings ingest.

Step 2 of the Tailwind walk-through. Every hour it fetches the turbine readings
for the hour that just ended and adds up the power produced in each city.

It shows how to run a Dag on a schedule. The readings come from a small
generator in this file, so the Dag parses and runs without any setup.
"""

from __future__ import annotations

import logging
import random
from collections import defaultdict
from datetime import UTC, datetime, timedelta

import pendulum

from airflow.sdk import dag, task

log = logging.getLogger(__name__)

DAG_DOC_MD = """
### Readings ingest

- **Problem:** Fetch the new readings every hour.
- **Level:** basic
- **Concept:** scheduling
- **Walk-through:** step 2

**Storyline**

Tailwind runs wind turbines in a few cities. The vendor publishes the readings
for each hour once the hour is over.

1. `fetch_readings` gets the readings for the hour before this run's time.
2. `total_by_city` adds up the power for each city.

A scheduled run represents a point in time (its logical date). A run started by
hand may have none, so the Dag falls back to the time it was triggered.

**When to use this example**

- Running a Dag on a schedule instead of triggering it by hand.
- Picking the time window a run works on.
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


# [START example_readings_ingest]
@dag(
    dag_id="example_readings_ingest",
    dag_display_name="Readings ingest",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example", "tutorial", "basic", "readings-pipeline", "scheduling"],
    doc_md=DAG_DOC_MD,
)
def readings_ingest():
    """Tutorial Dag: fetch each hour's turbine readings and add up the power per city."""

    @task
    def fetch_readings(dag_run=None) -> list[dict]:
        """Fetch the readings for the hour before this run's time."""
        run_time = (dag_run.logical_date or dag_run.run_after).astimezone(UTC)
        hour_end = run_time.replace(minute=0, second=0, microsecond=0)
        return fetch_from_vendor(hour_end - timedelta(hours=1))

    @task(multiple_outputs=False)
    def total_by_city(readings: list[dict]) -> dict[str, float]:
        """Add up the power for each city and log it."""
        totals: dict[str, float] = defaultdict(float)
        for reading in readings:
            totals[reading["city"]] += reading["power_kw"]
        for city, power_kw in sorted(totals.items()):
            log.info("%s: %.1f kW", city, power_kw)
        return {city: round(power_kw, 1) for city, power_kw in totals.items()}

    total_by_city(fetch_readings())


readings_ingest()
# [END example_readings_ingest]

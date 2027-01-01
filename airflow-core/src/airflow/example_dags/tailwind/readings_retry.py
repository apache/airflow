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
Tutorial example Dag: Tailwind readings retry.

Step 3 of the Tailwind walk-through. It fetches the same hourly turbine readings
as Readings ingest, but the vendor's service times out on the first try.

It shows how to retry a task that fails for a short time. The timeout is
simulated and happens on the first try of every run, so each run shows the same thing.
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
### Readings retry

- **Problem:** Try again when the source times out.
- **Level:** basic
- **Concept:** retries
- **Walk-through:** step 3

**Storyline**

Tailwind fetches the turbine readings every hour, but the vendor's service
sometimes times out. Trying again a little later is usually enough.

1. `fetch_readings` times out on its first try. Airflow waits for `retry_delay`,
   then runs the whole task again, and the second try gets the readings.
2. `total_by_city` adds up the power for each city. It only starts once
   `fetch_readings` has succeeded.

`retries` is the number of extra tries after the first one. The delay here is a
few seconds to keep the example short; the default is 5 minutes.

To see the retry again, trigger a new run. Clearing the task keeps counting tries,
so it won't time out a second time.

**When to use this example**

- Calling a service that can be unavailable for a short time.
- Running a task that is safe to run again: the same hour always gives the same readings.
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


# [START example_readings_retry]
@dag(
    dag_id="example_readings_retry",
    dag_display_name="Readings retry",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example", "tutorial", "basic", "readings-pipeline", "retries"],
    doc_md=DAG_DOC_MD,
)
def readings_retry():
    """Tutorial Dag: fetch each hour's turbine readings, trying again when the vendor times out."""

    @task(retries=2, retry_delay=timedelta(seconds=5))
    def fetch_readings(dag_run=None, ti=None) -> list[dict]:
        """Fetch the readings for the hour before this run's time; the first try times out."""
        # Airflow passes in `ti`, the running task instance; try_number starts at 1.
        if ti.try_number == 1:
            raise TimeoutError("The vendor's service did not answer in time")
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


readings_retry()
# [END example_readings_retry]

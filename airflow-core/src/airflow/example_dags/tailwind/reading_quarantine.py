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
Example Dag: Tailwind reading quarantine.

It fetches one hour of turbine readings, a few of them broken, sets the broken
ones aside and adds up the power produced in each city from the good ones.

It shows how to keep bad records from failing the whole batch. The broken readings
are simulated and are the same on every run, so each run shows the same thing.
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
### Reading quarantine

- **Problem:** Set bad records aside instead of failing the batch.
- **Level:** basic
- **Concept:** a quarantine (dead letter queue)

**Storyline**

Tailwind fetches the turbine readings every hour, but now and then a sensor
sends a reading without a power value, or with a negative one.

1. `fetch_readings` gets the readings for the hour before this run's time. Two of
   them are broken.
2. `validate_readings` checks each reading and separates the good ones from the bad
   ones, with the reason for each bad one.
3. `total_by_city` adds up the power for each city, using only the good readings.
4. `quarantine_readings` logs the bad readings, so someone can look into them.

This example only logs the bad readings, so it runs without any setup. A real
pipeline would store them in a table or a file, to fix and process them later.

**When to use this example**

- Processing a batch where a few bad records should not block the good ones.
- Keeping track of the records that were left out, and why.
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


# Turbines whose sensor sends a broken power value.
BROKEN_POWER_KW = {"wt-02": None, "wt-05": -50.0}


def fetch_with_broken_sensors(hour: datetime) -> list[dict]:
    """Return the vendor's readings, with a broken power value from a couple of sensors."""
    readings = fetch_from_vendor(hour)
    for reading in readings:
        if reading["turbine_id"] in BROKEN_POWER_KW:
            reading["power_kw"] = BROKEN_POWER_KW[reading["turbine_id"]]
    return readings


def get_invalid_reason(reading: dict) -> str | None:
    """Return what is wrong with a reading, or None if it is fine."""
    if reading["power_kw"] is None:
        return "power is missing"
    if reading["power_kw"] < 0:
        return "power is negative"
    return None


# [START example_reading_quarantine]
@dag(
    dag_id="example_reading_quarantine",
    dag_display_name="Reading quarantine",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["example", "basic", "readings-pipeline", "taskflow"],
    doc_md=DAG_DOC_MD,
)
def reading_quarantine():
    """Example Dag: set broken turbine readings aside and add up the power per city from the rest."""

    @task
    def fetch_readings(dag_run=None) -> list[dict]:
        """Fetch the readings for the hour before this run's time."""
        run_time = (dag_run.logical_date or dag_run.run_after).astimezone(UTC)
        hour_end = run_time.replace(minute=0, second=0, microsecond=0)
        return fetch_with_broken_sensors(hour_end - timedelta(hours=1))

    @task(multiple_outputs=True)
    def validate_readings(readings: list[dict]) -> dict[str, list[dict]]:
        """Separate the good readings from the bad ones, with the reason for each bad one."""
        valid = []
        invalid = []
        for reading in readings:
            reason = get_invalid_reason(reading)
            if reason:
                invalid.append({**reading, "reason": reason})
            else:
                valid.append(reading)
        return {"valid": valid, "invalid": invalid}

    @task(multiple_outputs=False)
    def total_by_city(readings: list[dict]) -> dict[str, float]:
        """Add up the power for each city and log it."""
        totals: dict[str, float] = defaultdict(float)
        for reading in readings:
            totals[reading["city"]] += reading["power_kw"]
        for city, power_kw in sorted(totals.items()):
            log.info("%s: %.1f kW", city, power_kw)
        return {city: round(power_kw, 1) for city, power_kw in totals.items()}

    @task
    def quarantine_readings(readings: list[dict]) -> None:
        """Log each bad reading and what is wrong with it."""
        for reading in readings:
            log.warning("%s (%s): %s", reading["turbine_id"], reading["city"], reading["reason"])

    checked = validate_readings(fetch_readings())
    total_by_city(checked["valid"])
    quarantine_readings(checked["invalid"])


reading_quarantine()
# [END example_reading_quarantine]

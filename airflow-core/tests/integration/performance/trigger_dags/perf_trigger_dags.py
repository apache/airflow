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
The triggerer load: deferred tasks firing over a window, Dag runs that miss a deadline, and asset watchers.

The deferred tasks start in the triggerer and resume on the workers, whose share is an empty method.
"""

from __future__ import annotations

import os
import tempfile
from datetime import datetime, timedelta

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.sensors.date_time import DateTimeSensorAsync
from airflow.providers.standard.triggers.file import FileDeleteTrigger
from airflow.sdk import DAG, Asset, AssetWatcher, AsyncCallback, DeadlineAlert, DeadlineReference

DEFERRED_TASK_COUNT = 50
DEADLINE_DAG_TASK_COUNT = 400
WATCHER_COUNT = 200
# The test creates these files to fire the watchers.
WATCHED_FILE_DIR = os.path.join(tempfile.gettempdir(), "perf_asset_watchers")

# Overridden by each run's conf.
PARAMS = {"fire_after_seconds": 60, "fire_window_seconds": 120}


def fire_time(fraction: str) -> str:
    """A target_time template: when the run started, plus fire_after_seconds, plus ``fraction`` of the window."""
    return (
        "{{ (dag_run.start_date + macros.timedelta(seconds=params.fire_after_seconds"
        f" + params.fire_window_seconds * {fraction})).isoformat() }}}}"
    )


def wait_for(task_id: str, fraction: str) -> DateTimeSensorAsync:
    # The scheduler defers the task without a worker; it resumes on a worker when its trigger fires.
    return DateTimeSensorAsync(task_id=task_id, target_time=fire_time(fraction), start_from_trigger=True)


with DAG(
    dag_id="perf_trigger_dag",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    params=PARAMS,
    tags=["perf"],
):
    # wait_<i> fires at i / DEFERRED_TASK_COUNT of the window; the test reads i back from the task id.
    for index in range(DEFERRED_TASK_COUNT):
        wait_for(f"wait_{index}", f"{index} / {DEFERRED_TASK_COUNT}")

with DAG(
    dag_id="perf_deadline_dag",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    params=PARAMS,
    tags=["perf"],
    # Misses its deadline while the hold task waits for the end of the window, so every run runs one
    # callback in the triggerer, which gets the whole serialized Dag.
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(seconds=30),
        callback=AsyncCallback("airflow.example_dags.example_deadline_alert.notify_deadline_missed"),
        name="perf_deadline",
    ),
):
    # The rest of the Dag only makes the serialized Dag as big as a large production one; the
    # scheduler marks empty tasks successful without a worker.
    wait_for("hold", "1") >> [
        EmptyOperator(task_id=f"task_{index}") for index in range(DEADLINE_DAG_TASK_COUNT)
    ]

with DAG(
    dag_id="perf_asset_watcher_dag",
    schedule=[
        Asset(
            f"perf_watched_{index}",
            watchers=[
                AssetWatcher(
                    name=f"perf_watcher_{index}",
                    trigger=FileDeleteTrigger(filepath=os.path.join(WATCHED_FILE_DIR, str(index))),
                )
            ],
        )
        for index in range(WATCHER_COUNT)
    ],
    start_date=datetime(2024, 1, 1),
    catchup=False,
    # Watchers are only registered for unpaused Dags, and no Dag processor runs to register them later.
    is_paused_upon_creation=False,
    tags=["perf"],
):
    EmptyOperator(task_id="on_assets")

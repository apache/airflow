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
How long a task waits after its upstream tasks finished, read from the finished task instances of a Dag.

For every task instance of an unmapped task with upstream tasks, it takes the time from the end of its last upstream task
instance to when it was scheduled and to when it started running. Plain SQL on columns both sides of a
comparison have, so it reads the schema of either.
"""

from __future__ import annotations

import statistics
from collections.abc import Mapping, Set

from sqlalchemy import text

from airflow import settings


def measure_dependency_latency(dag_id: str, upstream_task_ids: Mapping[str, Set[str]]) -> dict[str, float]:
    """
    Percentiles, in seconds, of upstream finished -> scheduled and upstream finished -> running.

    ``upstream_task_ids`` maps each task of the Dag to its upstream tasks. Only the current try of successful task
    instances with map index -1 is read, so mapped tasks are left out and a retried task counts from its last
    try.
    """
    if settings.engine is None:
        raise RuntimeError("the metadata database engine is not configured")
    with settings.engine.connect() as connection:
        rows = connection.execute(
            text(
                "SELECT run_id, task_id, scheduled_dttm, start_date, end_date FROM task_instance "
                "WHERE dag_id = :dag_id AND state = 'success' AND region_index = -1 AND working_set IS TRUE"
            ),
            {"dag_id": dag_id},
        ).all()
    by_key = {(row.run_id, row.task_id): row for row in rows}
    to_scheduled: list[float] = []
    to_running: list[float] = []
    for (run_id, task_id), row in by_key.items():
        upstream_keys = [(run_id, upstream_id) for upstream_id in upstream_task_ids[task_id]]
        if not upstream_keys or any(key not in by_key for key in upstream_keys):
            continue
        upstreams = [by_key[key] for key in upstream_keys]
        upstream_finished = max(upstream.end_date for upstream in upstreams)
        to_scheduled.append((row.scheduled_dttm - upstream_finished).total_seconds())
        to_running.append((row.start_date - upstream_finished).total_seconds())
    if len(to_running) < 2:
        raise RuntimeError(f"{dag_id} has {len(to_running)} finished task instances with upstream tasks")

    def compute_percentiles(values: list[float]) -> tuple[float, float, float]:
        cuts = statistics.quantiles(values, n=100)
        return cuts[49], cuts[94], max(values)

    scheduled_p50, scheduled_p95, scheduled_max = compute_percentiles(to_scheduled)
    running_p50, running_p95, running_max = compute_percentiles(to_running)
    return {
        "edges": len(to_running),
        "to_scheduled_p50": scheduled_p50,
        "to_scheduled_p95": scheduled_p95,
        "to_scheduled_max": scheduled_max,
        "to_running_p50": running_p50,
        "to_running_p95": running_p95,
        "to_running_max": running_max,
    }

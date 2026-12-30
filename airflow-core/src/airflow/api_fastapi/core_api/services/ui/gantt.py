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

from __future__ import annotations

from collections import defaultdict
from graphlib import TopologicalSorter
from statistics import median
from typing import TYPE_CHECKING

from sqlalchemy import select

from airflow.api_fastapi.core_api.datamodels.ui.gantt import GanttForecast, GanttTaskForecast
from airflow.models.dagrun import DagRun
from airflow.models.dynamic_region import SENTINEL_REGION_ID
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import DagRunState, TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.models.dagbag import DBDagBag

_HISTORY_LIMIT = 20
_MINIMUM_SAMPLES = 3


def _task_durations(run: DagRun, session: Session) -> dict[str, float]:
    # Limit runs before joining task instances so a large run cannot crowd out the rest.
    history = (
        select(DagRun.run_id)
        .where(
            DagRun.dag_id == run.dag_id,
            DagRun.created_dag_version_id == run.created_dag_version_id,
            DagRun.run_after < run.run_after,
            DagRun.state == DagRunState.SUCCESS,
        )
        .order_by(DagRun.run_after.desc(), DagRun.id.desc())
        .limit(_HISTORY_LIMIT)
        .subquery()
    )
    query = (
        select(TaskInstance.task_id, TaskInstance.start_date, TaskInstance.end_date)
        .join(history, TaskInstance.run_id == history.c.run_id)
        .where(
            TaskInstance.dag_id == run.dag_id,
            TaskInstance.dag_version_id == run.created_dag_version_id,
            TaskInstance.region_id == SENTINEL_REGION_ID,
            TaskInstance.region_index == -1,
            TaskInstance.state == TaskInstanceState.SUCCESS,
            TaskInstance.end_date > TaskInstance.start_date,
        )
    )
    samples: dict[str, list[float]] = defaultdict(list)
    for task_id, start, end in session.execute(query):
        samples[task_id].append((end - start).total_seconds())
    return {key: median(values) for key, values in samples.items() if len(values) >= _MINIMUM_SAMPLES}


def build_gantt_forecast(run: DagRun, *, dag_bag: DBDagBag, session: Session) -> GanttForecast:
    """Return a stable forecast for the UI to combine with live progress on each refresh."""
    result = GanttForecast(history_limit=_HISTORY_LIMIT, minimum_samples=_MINIMUM_SAMPLES, tasks=[])
    if run.created_dag_version_id is None or run.state not in (DagRunState.RUNNING, DagRunState.FAILED):
        return result
    dag = dag_bag.get_dag(run.created_dag_version_id, session=session)
    if dag is None:
        return result

    durations = _task_durations(run, session)
    upstream = {task.task_id: task.upstream_task_ids for task in dag.tasks}
    for task_id in TopologicalSorter(upstream).static_order():
        result.tasks.append(
            GanttTaskForecast(
                task_id=task_id,
                upstream_task_ids=sorted(upstream[task_id]),
                median_seconds=None if dag.task_dict[task_id].is_mapped else durations.get(task_id),
            )
        )
    return result

#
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
"""The context that Python code in the sidecar gets for a task of a language SDK runtime."""

from __future__ import annotations

from typing import TYPE_CHECKING

from airflow.sdk.api.datamodels._generated import TaskInstanceState
from airflow.sdk.execution_time.context import build_dag_run_context

if TYPE_CHECKING:
    from datetime import datetime

    from airflow.sdk.api.datamodels._generated import DagRun, TaskInstance
    from airflow.sdk.definitions.context import Context


def build_task_context(
    ti: TaskInstance, dag_run: DagRun, *, max_tries: int, start_date: datetime, multi_team: bool = False
) -> Context:
    """
    Build the template context of a task instance that has no Python task.

    It has the keys that come from the task instance and its Dag run, such as ``ti``, ``dag_run``, ``run_id``,
    ``ds``, ``ts``, ``var`` and ``conn``. It has no ``task``, ``dag`` or ``params``, and ``ti.task`` is None.

    So ``ti.xcom_pull(task_ids=...)`` needs an integer in ``map_indexes``, -1 for a task that is not mapped.
    Without one, the pull asks the Dag whether the task is mapped, and raises here. ``ti.get_previous_ti()``
    and ``ti.get_previous_dagrun()`` read the Dag too, so they always raise.
    """
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

    # Validation would reject the None of ``task`` and ``bundle_instance``. The call has validated ``ti``.
    runtime_ti = RuntimeTaskInstance.model_construct(
        **ti.model_dump(exclude_unset=True),
        task=None,
        bundle_instance=None,
        max_tries=max_tries,
        start_date=start_date,
        state=TaskInstanceState.RUNNING,
    )
    context = build_dag_run_context(dag_run, multi_team=multi_team)
    context["ti"] = runtime_ti  # type: ignore[typeddict-item]
    context["task_instance"] = runtime_ti  # type: ignore[typeddict-item]
    return context

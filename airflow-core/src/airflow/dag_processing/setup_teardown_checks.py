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
Check the setup and teardown tasks of a Dag a language SDK serialized.

Python checks setup and teardown tasks where the author writes them. A language SDK may check too, but the
Dag processor is what decides, so every language gets the same errors.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from airflow.models.task_coordinates import enclosing_loop
from airflow.task.trigger_rule import TriggerRule

if TYPE_CHECKING:
    from airflow.serialization.definitions.dag import SerializedDAG


def check_setup_teardown(dag: SerializedDAG) -> None:
    """Raise ``ValueError`` for a setup or teardown task Airflow cannot run as Python would."""
    for task in dag.task_dict.values():
        if task.is_setup and task.is_teardown:
            raise ValueError(f"Task {task.task_id!r} cannot be both a setup and a teardown")
        if task.on_failure_fail_dagrun and not task.is_teardown:
            raise ValueError(f"Task {task.task_id!r} sets on_failure_fail_dagrun but is not a teardown")
        if (task.is_setup or task.is_teardown) and (loop := enclosing_loop(task)) is not None:
            raise ValueError(
                f"Task {task.task_id!r} is a setup or teardown inside loop {loop.group_id!r}; "
                "loops cannot hold setup or teardown tasks"
            )
        if task.is_setup:
            _check_tasks_after_setup(dag, task.task_id)


def _check_tasks_after_setup(dag: SerializedDAG, setup_id: str) -> None:
    """Raise unless every task after a setup, other than a teardown, uses ``all_success``."""
    for task_id in sorted(dag.get_task(setup_id).downstream_task_ids):
        downstream = dag.get_task(task_id)
        if not downstream.is_teardown and downstream.trigger_rule != TriggerRule.ALL_SUCCESS:
            raise ValueError(
                f"Task {task_id!r} follows setup {setup_id!r} and has trigger rule "
                f"'{downstream.trigger_rule}'; tasks after a setup must use all_success"
            )

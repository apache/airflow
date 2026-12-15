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
Check the Dag result tasks of a Dag a language SDK serialized.

A Dag result is a task's return value. An empty task never runs and a task with ``do_xcom_push`` off pushes
nothing, so neither has a result to report. The Dag processor refuses both for a Dag a language SDK
serialized. A Python Dag is still accepted as written.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airflow.serialization.definitions.dag import SerializedDAG


def check_dag_result_tasks(dag: SerializedDAG) -> None:
    """Raise ``ValueError`` for a Dag result task that has no return value to report."""
    for task in dag.task_dict.values():
        if not task.returns_dag_result:
            continue
        if task.inherits_from_empty_operator:
            raise ValueError(
                f"Task {task.task_id!r} is a Dag result but is an empty task that never runs, "
                "so it has no result"
            )
        if not task.do_xcom_push:
            raise ValueError(
                f"Task {task.task_id!r} is a Dag result but sets do_xcom_push to false, so it has no result"
            )

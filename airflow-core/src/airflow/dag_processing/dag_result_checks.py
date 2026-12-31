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

A Dag result is a task's return value. A task with ``do_xcom_push`` off pushes nothing, so it has no
result to report. A condition or a switch returns what it decided, and that is not accepted as a result
either. The Dag processor refuses all of these tasks as a Dag result in a Dag a language SDK serialized. A
Python Dag is still accepted as written.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.serialized_objects import SerializedOperator


def check_dag_result_tasks(dag: SerializedDAG) -> None:
    """Raise ``ValueError`` for a Dag result task that pushes no XCom or is a condition or a switch."""
    for task in dag.task_dict.values():
        if not task.returns_dag_result:
            continue
        if not task.do_xcom_push:
            raise ValueError(
                f"Task {task.task_id!r} is a Dag result but sets do_xcom_push to false, so it has no result"
            )
        if _is_condition_or_switch(task):
            raise ValueError(f"Task {task.task_id!r} is a condition or a switch and cannot be a Dag result")


def _is_condition_or_switch(task: SerializedOperator) -> bool:
    """
    Tell a condition or a switch from the other tasks of a Dag a language SDK serialized.

    No serialized field marks a condition or a switch. Either one can skip downstream tasks and has no
    ``_operator_name``, so its operator name is its task type. Any other task that sets
    ``_can_skip_downstream``, such as the TypeScript SDK's ``approval()``, needs an ``_operator_name``
    that differs from its ``task_type``, or it is mistaken for a condition or a switch.
    """
    # TODO: Find a stricter way to tell whether a task is a condition or a switch, such as a serialized
    #  field that each SDK writes for one. This infers it from fields that serve other purposes.
    return task.inherits_from_skipmixin and task.operator_name == task.task_type

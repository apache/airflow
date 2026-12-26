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

from __future__ import annotations

from typing import TYPE_CHECKING

from pluggy import HookspecMarker

if TYPE_CHECKING:
    # These imports are for type checking only - no runtime dependency
    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
    from airflow.utils.state import TaskInstanceState
    from airflow_shared.state import TaskFailureKind

hookspec = HookspecMarker("airflow")


@hookspec
def on_task_instance_running(
    previous_state: TaskInstanceState | None,
    task_instance: RuntimeTaskInstance | TaskInstance,
):
    """Execute when task state changes to RUNNING. previous_state can be None."""


@hookspec
def on_task_instance_success(
    previous_state: TaskInstanceState | None,
    task_instance: RuntimeTaskInstance | TaskInstance,
):
    """Execute when task state changes to SUCCESS. previous_state can be None."""


@hookspec
def on_task_instance_failed(
    previous_state: TaskInstanceState | None,
    task_instance: RuntimeTaskInstance | TaskInstance,
    error: None | str | BaseException,
    failure_kind: TaskFailureKind | None,
    reason: str | None,
) -> None:
    """
    Execute when a task instance attempt fails. previous_state can be None.

    This also runs for an attempt that will be retried. ``task_instance.state`` is then
    ``UP_FOR_RETRY``, and ``FAILED`` when the task instance will not be retried. A listener that
    should only react to final failures can check ``task_instance.state``. ``failure_kind`` and
    ``reason`` carry the failure cause when Airflow can establish it, and are ``None`` otherwise.
    """


@hookspec
def on_task_instance_skipped(
    previous_state: TaskInstanceState | None,
    task_instance: RuntimeTaskInstance | TaskInstance,
):
    """
    Execute when a task instance skips itself during execution.

    This hook is called only when a task has started execution and then
    intentionally skips itself (e.g., by raising AirflowSkipException).

    Note: This function will NOT cover tasks that were skipped by scheduler, before execution began, such as:
        - Skips due to trigger rules (e.g., upstream failures)
        - Skips from operators like BranchPythonOperator, ShortCircuitOperator, or similar mechanisms
        - Any other situation in which the scheduler decides not to schedule a task for execution

    For comprehensive tracking of skipped tasks, use DAG-level listeners
    (on_dag_run_success/on_dag_run_failed) which may have access to all task states.

    :param previous_state: Previous state of the task instance (can be None)
    :param task_instance: The task instance object (RuntimeTaskInstance when called
        from task execution context, TaskInstance when called from API server)
    """


@hookspec
def on_task_instance_awaiting_input(
    previous_state: TaskInstanceState | None,
    task_instance: RuntimeTaskInstance,
):
    """
    Execute when a task instance stops to wait for a person, in state ``AWAITING_INPUT``.

    This runs on the worker each time a task parks, for example a Human-in-the-loop operator or
    ``request_input()`` in a Python task, and once per park for a task that parks more than once.
    When the answer arrives the task runs again and ``on_task_instance_running`` is called.
    If the answer arrives before the park is recorded, the task is scheduled again straight
    away and never shows as ``AWAITING_INPUT``, but this is still called.

    The listener gets the task instance, not the request. The subject, body and assigned users
    of the request are not passed.

    The task process is stopped ``[core] task_success_overtime`` seconds after the task parks,
    as it is after a task succeeds. Everything the process still does shares that time, so a
    listener has less than the full limit. One still running then is ended mid-call, with no
    exception raised in it. The task is not affected and resumes once it is answered. Give a
    call to another system a shorter timeout of its own.
    """

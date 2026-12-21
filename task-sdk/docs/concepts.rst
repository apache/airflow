 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Concepts
========

This section covers the fundamental concepts that Dag authors need to understand when working with the Task SDK.

.. note::

    For information about Airflow 3.x architectural changes and database access restrictions, see the "Upgrading to Airflow 3" guide in the main Airflow documentation.

Terminology
-----------
- **Task**: a Python function (decorated with ``@task``) or Operator invocation representing a unit of work in a Dag.
- **Task Execution**: the runtime machinery that executes user tasks in isolated subprocesses, managed via the Supervisor and Execution API.

Task Lifecycle
--------------

Understanding the task lifecycle helps Dag authors write more effective tasks and debug issues:

- **Scheduled**: The Airflow scheduler enqueues the task instance. The Executor assigns a workload token used for subsequent API authentication and validation with the Airflow API Server.
- **Queued**: Workers poll the queue to retrieve and reserve queued task instances.
- **Subprocess Launch**: The worker's Supervisor process spawns a dedicated subprocess (Task Runner) for the task instance, isolating its execution.
- **Run API Call**: The Supervisor sends a ``POST /run`` call to the Execution API to mark the task as running; the API server responds with a ``TIRunContext`` containing essential runtime information including:

  - ``dag_run``: Complete Dag run information (logical date, data intervals, configuration, etc.)
  - ``max_tries``: Maximum number of retry attempts allowed for this task instance
  - ``should_retry``: Boolean flag indicating whether the task should enter retry state or fail immediately on error
  - ``task_reschedule_count``: Number of times this task has been rescheduled
  - ``variables``: List of Airflow variables accessible to the task instance
  - ``connections``: List of Airflow connections accessible to the task instance
  - ``upstream_map_indexes``: Mapping of upstream task IDs to their map indexes for task mapping scenarios
  - ``next_method``: Method name to call when resuming from a deferred state (set when task resumes from a trigger)
  - ``next_kwargs``: Arguments to pass to the ``next_method`` (can be encrypted for sensitive data)
  - ``xcom_keys_to_clear``: List of XCom keys that need to be cleared and purged by the worker
- **Runtime Dependency Fetching**: During execution, if the task code requests Airflow resources (variables, connections, etc.), it writes a request to STDOUT. The Supervisor receives it and issues a corresponding API call, and writes the API response into the subprocess's STDIN.
- **Heartbeats & Token Renewal**: The Task Runner periodically emits ``POST /heartbeat`` calls through the Supervisor. Each call authenticates via JWT; if the token has expired, the API server returns a refreshed token in the ``Refreshed-API-Token`` header.
- **XCom Operations**: Upon successful task completion (or when explicitly invoked during execution), the Supervisor issues API calls to set or clear XCom entries for inter-task data passing.
- **State Patch**: When the task reaches a terminal (success/failed), deferred, or rescheduled state, the Supervisor invokes ``PATCH /state`` with the final task status and metadata.

Supervisor & Task Runner
------------------------

By default, a Supervisor process in the worker manages the execution of task instances:

- Spawns isolated subprocesses (Task Runners) for each task, following a parent–child model.
- Establishes dedicated STDIN, STDOUT, and log pipes to communicate with each subprocess.
- Proxies Execution API calls: forwards subprocess requests (e.g., variables, connections, XCom operations, state transitions) to the API server and relays responses.
- Monitors subprocess liveness via heartbeats and marks tasks as failed if heartbeats are missed.
- Generates and refreshes JWT tokens on behalf of subprocesses through heartbeat responses to ensure authenticated API calls.

A Task Runner subprocess provides a sandboxed environment where user task code runs:

- Receives startup messages (run parameters) via STDIN from the Supervisor.
- Executes the Python function or operator code in isolation.
- Emits logs through STDOUT and communicates runtime events (heartbeats, XCom messages) via the Supervisor.
- Performs final state transitions by sending authenticated API calls through the Supervisor.

Experimental threaded Python tasks
----------------------------------

For short tasks that submit work to another service and then defer, a dedicated
worker can reuse a Python process. The executor still assigns a slot to each
task instance. A thread runs the operator while its supervisor in the worker
owns the API client, task token, heartbeat and task log. Deferral releases the
slot as usual.

.. warning::

    Only use this mode when all code on the worker is trusted and thread-safe.
    Tasks from the same Dag bundle version share memory, imports and file
    descriptors. A crash can stop every task in that process. The task logs
    identify the lost host by its process ID. A task can also
    interfere with another task's channels. Use separate process workers when
    isolation matters.

For example, configure a Celery worker that consumes only the ``io_tasks``
queue. Set these environment variables on that worker and route eligible
operators to it with ``queue="io_tasks"``.

.. code-block:: bash

    export AIRFLOW__CELERY__POOL=threads
    export AIRFLOW__SDK__COORDINATORS='{"threads":{"classpath":"airflow.providers.celery.executors.threaded.CeleryThreadCoordinator","kwargs":{"max_hosts":24,"idle_seconds":60}}}'
    export AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{"io_tasks":"threads"}'

All queues mapped to the same coordinator in one worker share its pool of
hosts, even when several tasks arrive together. The coordinator uses Unix
sockets to pass file descriptors. It keeps at most
``max_hosts`` bundle processes and closes each after ``idle_seconds`` without
work. A new version can replace the oldest idle process. If all hosts are busy,
the Celery coordinator above returns the workload to its original queue after
a short delay. It preserves the pinned version and the Airflow try number.
The generic ``airflow.sdk.coordinators.threaded.ThreadCoordinator`` reports a
retryable launch error in this case, which can consume a task try.

If a replacement host fails to start, the worker reports a launch error and
frees the slot for the next task. The Celery coordinator only retries for
capacity when all hosts are busy.

If a bundle has no version, restart workers after changing its code. Otherwise
the host can keep using modules it already imported.

* Use ``get_current_context()`` for task details. Threads do not export
  ``AIRFLOW_CTX_*``. Avoid changing the environment, working directory or
  signal handlers. Threads created by operators can lose the task context.
* Set timeouts on external calls. Cancellation closes the task's SDK channel
  and asks the thread to stop. A blocking call can still finish and cause
  side effects. Make retries safe even if the previous call is still running.
* Keep Dag imports short. Python signal handlers and the signal-based
  ``dagbag_import_timeout`` are unavailable in task threads. A blocked import
  delays all other imports in the same host.
* Use local logging. Python output and logs follow the task's context.
  Native writes to file descriptors 1 and 2 go to the shared process.
* Route mapped tasks, tasks with ``execution_timeout`` or ``run_as_user``, and
  tasks with a team or default impersonation to process workers. The threaded
  runner rejects them before operator execution.

To revert, drain the worker, remove the queue mapping and restart with the
usual process pool.

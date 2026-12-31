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



DatabricksRunNowOperator
========================

Use the :class:`~airflow.providers.databricks.operators.databricks.DatabricksRunNowOperator` to trigger a run of an existing Databricks job
via `api/2.2/jobs/run-now <https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunNow>`_ API endpoint.


Using the Operator
^^^^^^^^^^^^^^^^^^

There are two ways to instantiate this operator. In the first way, you can take the JSON payload that you typically use
to call the ``api/2.2/jobs/run-now`` endpoint and pass it directly to our ``DatabricksRunNowOperator`` through the ``json`` parameter.

Another way to accomplish the same thing is to use the named parameters of the ``DatabricksRunNowOperator`` directly.
Note that there is exactly one named parameter for each top level parameter in the ``jobs/run-now`` endpoint.

The only required parameters are either:

* ``job_id`` - to specify ID of the existing Databricks job
* ``job_name`` - Name of the existing Databricks job. It will throw exception if job isn't found, of if there are multiple jobs with the same name.

All other parameters are optional and described in documentation for ``DatabricksRunNowOperator``.  For example, you can pass additional parameters to a job using one of the following parameters, depending on the type of tasks in the job:

* ``notebook_params``
* ``python_params``
* ``python_named_params``
* ``jar_params``
* ``spark_submit_params``
* ``idempotency_token``
* ``performance_target``
* ``repair_run``
* ``cancel_previous_runs``

Forwarding Airflow Dag params as Databricks job parameters
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

The Databricks ``api/2.2/jobs/run-now`` endpoint accepts a top-level `job_parameters
<https://docs.databricks.com/api/workspace/jobs/runnow#job_parameters>`_ field — a plain
``Dict[str, str]`` mapping parameter name to value — that overrides the job's defaults
for this run.

If ``job_parameters`` is not set in ``json`` and the operator's ``params`` dict is
non-empty, ``params`` is forwarded as ``job_parameters`` as-is, so Airflow Dag params can
be passed dynamically to a run without hardcoding them in ``json``. If ``json`` already
contains ``job_parameters``, it is left untouched. Params whose value resolves to ``None`` are
skipped, since Databricks has no value to receive for them. You can set
``forward_dag_params=False`` to disable this parameter forwarding behavior.

.. note::
  The Databricks API does not permit ``job_parameters`` to be used in combination with
  ``notebook_params``, ``python_params``, ``jar_params``, ``spark_submit_params``,
  ``python_named_params``, or ``dbt_commands``. Auto-forwarding is automatically skipped
  when any of those parameter slots are used.

.. code-block:: python

  run_now = DatabricksRunNowOperator(
      task_id="run_now",
      job_id=123,
      params={"env": "staging", "batch_size": "42"},
  )
  # The triggered run receives:
  #   job_parameters={"env": "staging", "batch_size": "42"}
  # i.e. the same dict, passed straight through to the run-now request body.

OpenLineage parent job information
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Set ``openlineage_inject_parent_job_info=True`` to add the standardized OpenLineage context to the
run's ``job_parameters`` under the ``OPENLINEAGE_CONTEXT`` key. The JSON value contains the Airflow
task as the parent job, with ``jobType`` set to ``BATCH/AIRFLOW/TASK``. When the current Airflow Dag
is the root job, its ``jobType`` is set to ``BATCH/AIRFLOW/DAG``. For a root inherited through
``DagRun.conf``, the job type is copied from ``conf["openlineage"]["rootParentJobType"]`` when that
mapping is present; otherwise, the root job has no ``jobType`` facet. This follows the context format
introduced in `OpenLineage #4682 <https://github.com/OpenLineage/OpenLineage/pull/4682>`_.

``OPENLINEAGE_CONTEXT`` is a Databricks job parameter, not an operating-system environment variable.
The Databricks task must expose the parameter to the downstream OpenLineage integration through its
own configuration channel (for example, ``spark.openlineage.context`` for OpenLineage Spark or the
``OPENLINEAGE_CONTEXT`` environment variable for dbt).

The option defaults to the ``openlineage.spark_inject_parent_job_info`` configuration value. Existing
OpenLineage context job parameters are preserved. Injection is skipped when a legacy parameter slot
such as ``notebook_params`` or ``spark_submit_params`` is used because Databricks does not allow those
slots to be combined with ``job_parameters``.

.. code-block:: python

  run_now = DatabricksRunNowOperator(
      task_id="run_now",
      job_id=123,
      openlineage_inject_parent_job_info=True,
  )


Durable execution
^^^^^^^^^^^^^^^^^

``DatabricksRunNowOperator`` triggers a run of an existing job and then polls it to completion on
the worker. By default the operator runs in a *durable* mode that makes this crash-safe: the
Databricks run id is persisted to :doc:`task state store
<apache-airflow:core-concepts/task-state-store>` before polling begins, so if the worker crashes
or is preempted and the task is retried, the operator reconnects to the run that is already
executing on Databricks instead of triggering a duplicate run of the same job.

On retry the operator checks the prior run's state:

* if it is still running, the operator reconnects and continues polling
* if it already succeeded, the operator returns immediately without triggering a new run
* if it failed, timed out or was canceled (result state ``FAILED``, ``TIMEDOUT`` or ``CANCELED``),
  the operator repairs that run on Airflow 3.5 and later, rerunning only the failed tasks. It
  triggers a fresh run instead when ``resume_on_retry=False``, when ``cancel_previous_runs=True``,
  when ``databricks_repair_reason_new_settings`` is set and the failure matches none of its reasons,
  or on Airflow below 3.5
* if it never ran, for example ``SKIPPED`` because the job hit its maximum concurrent runs, or its
  history expired so the run no longer exists, the operator triggers a fresh run

This avoids triggering the same Databricks job twice when a worker is lost mid-run, which is common
for long-running jobs.

Durable execution requires Airflow 3.3 or newer, since it relies on the task state store. On earlier
Airflow versions the flag is a no-op and the operator always triggers a fresh run on retry,
exactly as before. If the task state store is unavailable at runtime, the operator logs that crash
recovery is disabled and behaves the same way.

``[state_store] default_retention_days`` (30 days by default) is stamped on the run id when it is
stored, so a retry that comes later than that finds nothing and triggers a fresh run instead of
reconnecting, whatever schedule ``airflow state-store clean`` runs on. Size that setting against
your longest ``retry_delay``.

Clearing a task instance from the UI or the REST API (so ``airflowctl`` too) deletes the stored run
id by default from Airflow 3.4. Every other clear, such as ``airflow tasks clear`` or clearing a
whole Dag run, does so from Airflow 3.5. To keep it, tick **Keep task state and resume** in the
Clear dialog, or send ``"keep_task_state": true`` in the request. The **Keep task state on clear**
UI setting ticks that box by default. From Airflow 3.5, ``airflow tasks clear --keep-task-state``
keeps it too. The next attempt then reads the stored run id back. In synchronous mode, what the next
attempt does depends on the state of the Databricks run at that point:

.. list-table::
   :header-rows: 1
   :widths: 20 40 40

   * - Run state
     - Default clear
     - Clear that keeps task state
   * - Still running (the task had already failed, or its worker died)
     - Triggers a new job run. The first one keeps running, unless ``cancel_previous_runs=True``
       cancels it first.
     - Reconnects to the running run.
   * - Succeeded
     - Triggers a new job run.
     - Returns right away without triggering another one.
   * - Failed, timed out or canceled
     - Triggers a new job run.
     - Repairs the run (Airflow 3.5+), except in the cases listed above, which trigger a new job run.

With ``deferrable=True``, the operator does not store the run id, so the next attempt triggers a
new job run whether or not task state was kept.

With ``[state_store] clear_on_success`` on, the stored run id is deleted when the task succeeds, so
clearing a succeeded task submits again even when task state is kept.

Keep task state when a run is still running and nothing about the code or inputs changed, so
you don't pay for two. This assumes the run survives the clear; keeping task state does not
prevent cancellation via ``on_kill``. See :doc:`apache-airflow:core-concepts/resumable-tasks`
for the ways of clearing.

Clearing a task that is still running cancels the run via ``on_kill``, also when the task is
deferred (Airflow 3.3+), so the next attempt finds it canceled.

To opt out and always trigger a fresh run on retry, set ``durable=False``:

.. code-block:: python

  run_now = DatabricksRunNowOperator(
      task_id="run_now",
      job_id=123,
      durable=False,
  )

Durable execution applies to the synchronous path. When ``deferrable=True`` is set, the Triggerer
already tracks the run across the wait, so deferrable mode takes precedence and ``durable`` has no
effect.

Durable execution requires Airflow 3.3 or newer, since it relies on the task state store. Below
3.3, ``durable`` has no effect either way: setting it explicitly only emits a warning, and the
operator always triggers a fresh run on retry, exactly as before this feature existed.


Explicit assets
^^^^^^^^^^^^^^^

Use ``outlets`` to declare the Unity Catalog tables that the job writes to,
using :class:`~airflow.providers.databricks.assets.databricks.UnityTableIdentity`::

    from airflow.providers.databricks.assets.databricks import UnityTableIdentity

    table = UnityTableIdentity(
        host="my-workspace.cloud.databricks.com",
        catalog="main",
        schema="default",
        table="my_airflow_table",
    )

    DatabricksRunNowOperator(
        task_id="run_now",
        job_id=jobs_create_named.output,
        outlets=[table.to_asset()],
    )

An outlet is a declared output asset and does not automatically verify that the
job produced a new table commit.

When ``wait_for_termination=False``, a successful task means that the Databricks
run was submitted successfully, not that the declared table was refreshed.
The operator emits a warning when outlets are configured in this mode.

With synchronous or deferrable execution, task success follows successful remote
completion. A declared outlet does not prove that a new Delta commit was written.
If downstream tasks need the table to be ready, use ``wait_for_termination=True``,
:ref:`DatabricksJobRunSensor <howto/sensor:DatabricksJobRunSensor>` or ``DatabricksSqlSensor``.
Remote failure or cancellation does not produce a successful outlet event.

.. _howto/sensor:DatabricksJobRunSensor:

DatabricksJobRunSensor
======================

Use the :class:`~airflow.providers.databricks.sensors.databricks.DatabricksJobRunSensor` to wait for an
existing Databricks job run, or for one task in it. The run can be started by another Dag, by a schedule in
Databricks or by any other system. For a run that the same Dag starts, ``DatabricksRunNowOperator`` with
``deferrable=True`` is usually simpler.

The sensor only reads the run. Clearing, failing or timing out the sensor never cancels it. The connection
needs the ``CAN VIEW`` permission on the job.

Using the Sensor
^^^^^^^^^^^^^^^^

Wait for a whole run:

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_job_run_sensor.py
    :language: python
    :dedent: 4
    :start-after: [START howto_sensor_databricks_job_run]
    :end-before: [END howto_sensor_databricks_job_run]

Wait for one task in the run. The sensor succeeds as soon as that task succeeds, even if other tasks are still
running, and it follows automatic retries of the task:

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_job_run_sensor.py
    :language: python
    :dedent: 4
    :start-after: [START howto_sensor_databricks_job_run_task]
    :end-before: [END howto_sensor_databricks_job_run_task]

In these examples, the task that starts the run uses ``wait_for_termination=False``. Otherwise it already waits
for the whole run itself. It must also push XComs, which is the default (``do_xcom_push=True``).

If another system starts the run, it can pass the run ID in the Dag run configuration. In a Databricks job, the
`dynamic value reference <https://docs.databricks.com/aws/en/jobs/dynamic-value-references>`_
``{{job.run_id}}`` gives this ID.

.. code-block:: python

    DatabricksJobRunSensor(
        task_id="wait_for_external_run",
        run_id="{{ dag_run.conf['databricks_run_id'] }}",
        mode="reschedule",
    )

To wait for several tasks of one run, map the sensor over the task keys:

.. code-block:: python

    DatabricksJobRunSensor.partial(
        task_id="wait_for_task",
        run_id=run_now.output["run_id"],
        mode="reschedule",
    ).expand(databricks_task_key=["bronze", "silver"])

Pass the ID of the job run, not the ID of a task run. A task run ID is accepted, but the sensor then follows
only that one attempt. For a ``For each`` task, use the key of the outer task.

Outcome
^^^^^^^

Only the result state ``SUCCESS`` counts as success, as in the Databricks operators. All other final states
fail the sensor. This includes ``SUCCESS_WITH_FAILURES``, and tasks that did not run because a condition
excluded them. To accept a run with ``SUCCESS_WITH_FAILURES``, wait for all tasks that no other task depends
on, instead of the whole run.

A repair keeps the run ID. If the sensor failed before the run was repaired, clear the sensor, or give it
``retries`` with a long enough ``retry_delay``. On Airflow 2.11 in ``reschedule`` mode, all tries share one
``timeout``, so it must also cover the failed tries and the retry delays.

With ``soft_fail=True`` or ``never_fail=True``, a failed run skips the sensor. With ``silent_fail=True``, a
failed run is only logged, and the sensor keeps checking until its timeout.

Databricks can queue a run for up to 48 hours, so set ``timeout`` to match your job and prefer
``mode="reschedule"``. Databricks removes runs after 60 days. A sensor for an older run fails.

If the run updates a table, declare ``outlets`` on the sensor and not on the operator that starts the run. The
asset event is then sent only after the run, or the task, has succeeded.

The sensor cannot be placed inside a ``DatabricksWorkflowTaskGroup``.

DatabricksRunNowDeferrableOperator
==================================

Deferrable version of the :class:`~airflow.providers.databricks.operators.databricks.DatabricksRunNowOperator` operator.

It allows to utilize Airflow workers more effectively using `new functionality introduced in Airflow 2.2.0 <https://airflow.apache.org/docs/apache-airflow/2.2.0/concepts/deferring.html#triggering-deferral>`_

.. _howto/operator:DatabricksRunNowOperator:retry-args:

Retry args in deferrable mode
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When ``deferrable=True``, the ``databricks_retry_args`` dictionary is serialized across the
trigger boundary and must contain only values that Airflow serde can serialize. Primitive
values such as ``int``, ``float``, ``str``, ``bool``, ``None``, ``dict``, and ``list`` are
the common safe choices.

For controlling attempt count and delay in deferrable mode, leave
``databricks_retry_args`` unset and use the dedicated operator parameters
``databricks_retry_limit`` and ``databricks_retry_delay``. When ``databricks_retry_args`` is
set, these dedicated parameters are ignored for the hook retry policy.

Serialization validation only verifies that values can cross the trigger boundary; it does
not verify that the supplied keys and values are valid or meaningful ``tenacity.Retrying``
keyword arguments. Custom tenacity strategy objects (``stop``, ``wait``, ``before``, etc.)
require callable objects, which are not serialization-safe in deferrable mode. The hook always
replaces supplied ``retry`` and ``after`` values, so setting them has no effect in either mode.

**Not supported** in deferrable mode (will raise ``ValueError`` when the task defers; the
Databricks run has already been submitted at that point):

.. code-block:: python

    from tenacity import stop_after_attempt, wait_incrementing

    # Tenacity strategy objects — NOT serializable
    databricks_retry_args = {"stop": stop_after_attempt(3)}
    databricks_retry_args = {"wait": wait_incrementing(start=30, increment=30)}

If you need custom ``stop`` or ``wait`` strategies, use the non-deferrable
:class:`~airflow.providers.databricks.operators.databricks.DatabricksRunNowOperator` (``deferrable=False``).
Setting non-empty ``databricks_retry_args`` replaces the hook's default retry policy rather
than merging with it, so supply both ``stop`` and ``wait``. Otherwise, Tenacity defaults to
``stop_never`` and ``wait_none()``, which retries persistently retryable API errors forever
without backoff.

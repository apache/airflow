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



.. _howto/operator:DatabricksSubmitRunOperator:


DatabricksSubmitRunOperator
===========================

Use the :class:`~airflow.providers.databricks.operators.databricks.DatabricksSubmitRunOperator` to submit
a new Databricks job via Databricks `api/2.2/jobs/runs/submit <https://docs.databricks.com/dev-tools/api/latest/jobs.html#operation/JobsRunsSubmit>`_ API endpoint.


Using the Operator
------------------

There are three ways to instantiate this operator. In the first way, you can take the JSON payload that you typically use
to call the ``api/2.2/jobs/runs/submit`` endpoint and pass it directly to our ``DatabricksSubmitRunOperator`` through the
``json`` parameter.  With this approach you get full control over the underlying payload to Jobs REST API, including
execution of Databricks jobs with multiple tasks, but it's harder to detect errors because of the lack of the type checking.

.. code-block:: python

  json = {
      "new_cluster": {"spark_version": "2.1.0-db3-scala2.11", "num_workers": 2},
      "notebook_task": {
          "notebook_path": "/Users/airflow@example.com/PrepareData",
      },
  }
  notebook_run = DatabricksSubmitRunOperator(task_id="notebook_run", json=json)

The second way to accomplish the same thing is to use the named parameters of the ``DatabricksSubmitRunOperator`` directly. Note that there is exactly
one named parameter for each top level parameter in the ``runs/submit`` endpoint.  When using named parameters you must specify the following:

* Task specification - it should be one of:

  * ``spark_jar_task`` - main class and parameters for the JAR task
  * ``notebook_task`` - notebook path and parameters for the task
  * ``spark_python_task`` - python file path and parameters to run the python file with
  * ``spark_submit_task`` - parameters needed to run a ``spark-submit`` command
  * ``pipeline_task`` - parameters needed to run a Delta Live Tables pipeline
  * ``dbt_task`` - parameters needed to run a dbt project

* Cluster specification - it should be one of:
  * ``new_cluster`` - specs for a new cluster on which this task will be run
  * ``existing_cluster_id`` - ID for existing cluster on which to run this task

* ``pipeline_task`` - may refer to either a ``pipeline_id`` or ``pipeline_name``

In the case where both the json parameter **AND** the named parameters
are provided, they will be merged together. If there are conflicts during the merge,
the named parameters will take precedence and override the top level ``json`` keys.

Currently the named parameters that ``DatabricksSubmitRunOperator`` supports are
    - ``spark_jar_task``
    - ``notebook_task``
    - ``spark_python_task``
    - ``spark_submit_task``
    - ``pipeline_task``
    - ``dbt_task``
    - ``git_source``
    - ``new_cluster``
    - ``existing_cluster_id``
    - ``libraries``
    - ``environments``
    - ``run_name``
    - ``timeout_seconds``
    - ``performance_target``

.. code-block:: python

  new_cluster = {"spark_version": "10.1.x-scala2.12", "num_workers": 2}
  notebook_task = {
      "notebook_path": "/Users/airflow@example.com/PrepareData",
  }
  notebook_run = DatabricksSubmitRunOperator(
      task_id="notebook_run", new_cluster=new_cluster, notebook_task=notebook_task
  )

Another way to do is use the param tasks to pass array of objects to instantiate this operator. Here the value of tasks param that is used to invoke ``api/2.2/jobs/runs/submit`` endpoint is passed through the ``tasks`` param in ``DatabricksSubmitRunOperator``. Instead of invoking single task, you can pass array of task and submit a one-time run.

.. code-block:: python

  tasks = [
      {
          "new_cluster": {"spark_version": "2.1.0-db3-scala2.11", "num_workers": 2},
          "notebook_task": {"notebook_path": "/Users/airflow@example.com/PrepareData"},
      }
  ]
  notebook_run = DatabricksSubmitRunOperator(task_id="notebook_run", tasks=tasks)


Forwarding Airflow Dag params as task parameters
------------------------------------------------

Unlike ``api/2.2/jobs/create`` and ``api/2.2/jobs/run-now``, the
``api/2.2/jobs/runs/submit`` endpoint has no top-level parameter slot — each task in
``tasks`` carries its own parameters whose shape depends on the task type.

If the operator's ``params`` dict is non-empty, it is forwarded as-is into the
dict-shaped parameter slot of every task in ``json`` whose corresponding field is empty:

* ``notebook_task.base_parameters`` (e.g. for ``notebook_task``)
* ``python_wheel_task.named_parameters``
* ``sql_task.parameters``
* ``run_job_task.job_parameters``

Tasks whose only parameter slot is ``List[str]`` (``spark_jar_task``, ``spark_python_task``,
``spark_submit_task``) are skipped because there is no canonical mapping from a key/value
dict to a positional argument list — pass those parameters explicitly via the ``json``
or ``tasks`` argument. A ``python_wheel_task`` that already has positional ``parameters`` is
also skipped, because the Databricks API rejects ``parameters`` together with
``named_parameters``. The same goes for a ``run_job_task`` that already has a legacy parameter
slot (``python_params``, ``notebook_params``, ``jar_params``, ``python_named_params``, ...),
which the Databricks API does not allow together with ``job_parameters``.

Params whose value resolves to ``None`` are skipped, since Databricks has no value to
receive for them.

.. code-block:: python

  notebook_run = DatabricksSubmitRunOperator(
      task_id="notebook_run",
      notebook_task={"notebook_path": "/Users/airflow@example.com/PrepareData"},
      new_cluster={"spark_version": "15.4.x-scala2.12", "num_workers": 2},
      params={"env": "dev", "shard": "1"},
  )
  # The submitted run's notebook_task.base_parameters becomes:
  #   {"env": "dev", "shard": "1"}
  # i.e. the same dict, copied into the task's dict-shaped parameter slot.


OpenLineage parent context
--------------------------

Set ``openlineage_inject_parent_job_info=True`` to inject the standardized OpenLineage context into
the dict-shaped parameter slot of each supported task. The context is passed under the
``OPENLINEAGE_CONTEXT`` key and includes the Airflow task as a ``BATCH/AIRFLOW/TASK`` parent. The root
job is marked as ``BATCH/AIRFLOW/DAG`` when it is the current Airflow Dag. For a root inherited
through ``DagRun.conf``, its job type is copied from
``conf["openlineage"]["rootParentJobType"]`` when available and otherwise omitted.

For tasks with a ``new_cluster``, the operator also retains the existing injection into
``new_cluster.spark_conf``. Tasks that only accept positional list parameters
(``spark_jar_task``, ``spark_python_task``, or ``spark_submit_task``) receive the context only when
their Spark configuration can be injected.


Examples
--------

Specifying parameters as JSON
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

An example usage of the DatabricksSubmitRunOperator is as follows:

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks.py
    :language: python
    :start-after: [START howto_operator_databricks_json]
    :end-before: [END howto_operator_databricks_json]

Using named parameters
^^^^^^^^^^^^^^^^^^^^^^

You can also use named parameters to initialize the operator and run the job.

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks.py
    :language: python
    :start-after: [START howto_operator_databricks_named]
    :end-before: [END howto_operator_databricks_named]

Durable execution
-----------------

``DatabricksSubmitRunOperator`` submits a run and then polls it to completion on the worker.
By default the operator runs in a *durable* mode that makes the runs crash-safe: the Databricks
run id is persisted to :doc:`task state store <apache-airflow:core-concepts/task-state-store>`
before polling begins, so if the worker crashes or is preempted and the task is retried, the
operator reconnects to the run that is already executing on Databricks instead of submitting a
duplicate.

On retry the operator checks the prior run's state:

* if it is still running, the operator reconnects and continues polling
* if it already succeeded, the operator returns immediately without resubmitting
* if it failed terminally, the operator submits a fresh run

This avoids redundant Databricks job submissions when a worker is lost mid-run, which is common for
long-running jobs.

Durable execution requires Airflow 3.3 or newer, since it relies on the task state store. On
earlier Airflow versions the flag is a no-op and the operator always submits a fresh
run on retry, exactly as before. If the task state store is unavailable at runtime, the
operator logs that crash recovery is disabled and behaves the same way.

``[state_store] default_retention_days`` (30 days by default) is stamped on the run id when it is
stored, so a retry that comes later than that finds nothing and submits a fresh run instead of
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
     - Submits a new run. The first one keeps running.
     - Reconnects to the running run.
   * - Succeeded
     - Submits a new run.
     - Returns right away without submitting another one.
   * - Failed or canceled
     - Submits a new run.
     - Submits a new run.

With ``deferrable=True``, the operator does not store the run id, so the next attempt submits a new
run whether or not task state was kept.

With ``[state_store] clear_on_success`` on, the stored run id is deleted when the task succeeds, so
clearing a succeeded task submits again even when task state is kept.

Keep task state when a run is still running and nothing about the code or inputs changed, so
you don't pay for two. This assumes the run survives the clear; keeping task state does not
prevent cancellation via ``on_kill``. See :doc:`apache-airflow:core-concepts/resumable-tasks`
for the ways of clearing.

Clearing a task that is still running cancels the run via ``on_kill``, also when the task is
deferred (Airflow 3.3+), so the next attempt finds it canceled.

To opt out and always submit a fresh run on retry, set ``durable=False``:

.. code-block:: python

  notebook_run = DatabricksSubmitRunOperator(
      task_id="notebook_run",
      notebook_task={"notebook_path": "/Users/airflow@example.com/PrepareData"},
      new_cluster={"spark_version": "15.4.x-scala2.12", "num_workers": 2},
      durable=False,
  )

Durable execution applies to the synchronous path. When ``deferrable=True`` is set, the
Triggerer already tracks the run across the wait, so deferrable mode takes precedence and
``durable`` has no effect.

Durable execution requires Airflow 3.3 or newer, since it relies on the task state store. Below
3.3, ``durable`` has no effect either way: setting it explicitly only emits a warning, and the
operator always submits a fresh run on retry, exactly as before this feature existed.


Explicit assets
---------------

Use ``outlets`` to declare the Unity Catalog tables that the submitted run writes to,
using :class:`~airflow.providers.databricks.assets.databricks.UnityTableIdentity`::

    from airflow.providers.databricks.assets.databricks import UnityTableIdentity

    table = UnityTableIdentity(
        host="my-workspace.cloud.databricks.com",
        catalog="main",
        schema="default",
        table="my_airflow_table",
    )

    DatabricksSubmitRunOperator(
        task_id="spark_jar_task",
        new_cluster=new_cluster,
        spark_jar_task={"main_class_name": "com.example.ProcessData"},
        libraries=[{"jar": "dbfs:/lib/etl-0.1.jar"}],
        outlets=[table.to_asset()],
    )

An outlet is a declared output asset. It does not automatically verify that the
job produced a new table commit.

When ``wait_for_termination=False``, a successful task means that the
Databricks run was submitted successfully, not that the declared table was
refreshed. The operator emits a warning when outlets are configured in this mode.

With synchronous or deferrable execution, task success follows successful remote
completion. A declared outlet does not prove that a new Delta commit was written.
If downstream tasks need the table to be ready, use ``wait_for_termination=True``
or ``DatabricksSqlSensor``. Remote failure or cancellation does not produce a
successful outlet event.

DatabricksSubmitRunDeferrableOperator
=====================================

Deferrable version of the :class:`~airflow.providers.databricks.operators.databricks.DatabricksSubmitRunOperator` operator.

It allows to utilize Airflow workers more effectively using `new functionality introduced in Airflow 2.2.0 <https://airflow.apache.org/docs/apache-airflow/2.2.0/concepts/deferring.html#triggering-deferral>`_

.. _howto/operator:DatabricksSubmitRunOperator:retry-args:

Retry args in deferrable mode
-----------------------------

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
:class:`~airflow.providers.databricks.operators.databricks.DatabricksSubmitRunOperator` (``deferrable=False``).
Setting non-empty ``databricks_retry_args`` replaces the hook's default retry policy rather
than merging with it, so supply both ``stop`` and ``wait``. Otherwise, Tenacity defaults to
``stop_never`` and ``wait_none()``, which retries persistently retryable API errors forever
without backoff.

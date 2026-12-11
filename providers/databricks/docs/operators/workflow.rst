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

.. _howto/operator:DatabricksWorkflowTaskGroup:


DatabricksWorkflowTaskGroup
===========================

Use the :class:`~airflow.providers.databricks.operators.databricks_workflow.DatabricksWorkflowTaskGroup` to launch and monitor
Databricks notebook job runs as Airflow tasks. The task group launches a `Databricks Workflow <https://docs.databricks.com/en/workflows/index.html/>`_ and runs the notebook jobs from within it.

There are a few advantages to defining your Databricks Workflows in Airflow:

=======================================  =============================================  =================================
Authoring interface                      via Databricks (Web-based with Databricks UI)  via Airflow(Code with Airflow Dag)
=======================================  =============================================  =================================
Workflow compute pricing                 ✅                                             ✅
Notebook code in source control          ✅                                             ✅
Workflow structure in source control     ✅                                             ✅
Retry from beginning                     ✅                                             ✅
Retry single task                        ✅                                             ✅
Task groups within Workflows                                                            ✅
Trigger workflows from other Dags                                                       ✅
Workflow-level parameters                                                               ✅
=======================================  =============================================  =================================

Examples
--------

Example of what a Dag looks like with a DatabricksWorkflowTaskGroup
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_workflow.py
    :language: python
    :start-after: [START howto_databricks_workflow_notebook]
    :end-before: [END howto_databricks_workflow_notebook]

With this example, Airflow will produce a job named ``<dag_name>.test_workflow_<USER>_<GROUP_ID>`` that will
run task ``notebook_1`` and then ``notebook_2``. The job will be created in the databricks workspace
if it does not already exist. If the job already exists, it will be updated to match
the workflow defined in the Dag.

The following image displays the resulting Databricks Workflow in the Airflow UI (based on the above example provided)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
.. image:: ../img/databricks_workflow_task_group_airflow_graph_view.png

The corresponding Databricks Workflow  in the Databricks UI for the run triggered from the Airflow Dag is depicted below
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. image:: ../img/workflow_run_databricks_graph_view.png


To minimize update conflicts, we recommend that you keep parameters in the ``notebook_params`` of the
``DatabricksWorkflowTaskGroup`` and not in the ``DatabricksNotebookOperator`` whenever possible.
This is because, tasks in the ``DatabricksWorkflowTaskGroup`` are passed in on the job trigger time and
do not modify the job definition.

Repairing a failed workflow run
-------------------------------

When a Databricks Workflow run fails, each task instance of the task group exposes repair links in the
Airflow UI:

* **Repair a single task** (on a notebook/task operator) re-runs that one Databricks task.
* **Repair All Failed Tasks** (on the ``launch`` task) re-runs every failed task of the run.

Clicking a repair link calls the Databricks `repair_run <https://docs.databricks.com/api/workspace/jobs/repairrun>`_
API on the existing run (continuing the repair chain via ``latest_repair_id``) and reruns the dependent
tasks, then clears the corresponding Airflow task instances and their downstream tasks so the run resumes
without having to clear the whole Dag.

On Airflow 3.1.1+ the repair action is served by a FastAPI endpoint registered by the
``DatabricksWorkflowPlugin``; the set of failed tasks is resolved from the live Databricks run state. The
links are stored when the tasks run, so they appear for runs executed after the provider is installed.
Airflow 3.0 to 3.1.0 do not offer repair links. On Airflow 2 the repair action is served by the legacy
Flask-AppBuilder view. In both cases the repair links are authorized with Dag-run edit access.

.. note::

    On Airflow 3 the repair endpoint reads the ``launch`` task's XCom result directly from the metadata
    database on the API server. Repair is therefore not supported when a custom XCom backend stores XCom
    values outside the metadata database.

.. _howto/operator:DatabricksRepairFailedOperator:

Repairing a failed workflow run automatically
---------------------------------------------

All tasks of a ``DatabricksWorkflowTaskGroup`` share one Databricks run, so an Airflow retry of a failed
task finds the same failed attempt again. To recover without a person clicking a repair link, put a
:class:`~airflow.providers.databricks.operators.databricks_workflow.DatabricksRepairFailedOperator`
after the group:

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_workflow.py
    :language: python
    :start-after: [START howto_databricks_workflow_repair_failed]
    :end-before: [END howto_databricks_workflow_repair_failed]

With its default ``all_done`` trigger rule, the operator runs once every task of the group has finished,
including the Databricks task retries set with ``max_retries``. It waits for the Databricks run to finish,
and does nothing if every task of the run succeeded. If the run failed, timed out or succeeded with
failures (a task failed, but a task that runs anyway, for example with ``run_if`` set to ``ALL_DONE``,
succeeded after it), it re-runs all failed tasks of the run with the Databricks repair API, together with
the tasks that were skipped because a task they depend on failed, and waits for the result. It repairs up
to ``max_repair_attempts`` times (one by default) and fails if the run still does not succeed, which fails
the Dag run. A cancelled run is not repaired. If the group was skipped, for example by a branch, the
operator is skipped too.

``max_repair_attempts`` counts the repairs of one try of the operator. If you give it Airflow ``retries``,
each retry repairs the run again, after ``retry_delay``.

A repair re-runs the failed tasks with the same settings, so whether it helps depends on what has already
retried them. On classic compute without ``max_retries``, nothing has retried them yet, so the repair is
their first retry. On serverless compute, where Databricks retries a failed task on its own, or when a task
sets ``max_retries``, the failed tasks were already retried in the same run, and a repair right after the
run ends helps only if the cause has gone away, for example an external system that was down for a short
time. To give such a cause time to go away, set ``retries`` and ``retry_delay`` on the repair task rather
than raising ``max_repair_attempts``. A repair does not help a task that fails the same way every time,
such as a bug in its code or a cluster too small for its data.

Clearing the repair task while its repair is running cancels that repair, the same as marking it failed.
The new try does not repair a cancelled run, so it fails. Wait for the repair to finish before clearing
the task.

After a successful repair:

* The failed tasks of the group stay failed in Airflow, but the Dag run succeeds, because the repair task
  is downstream of them. Attach the tasks that should run after the group to the repair task, not to the
  group.
* Clearing a failed task of the group picks up the repaired attempt and marks it successful, without
  running anything on Databricks.

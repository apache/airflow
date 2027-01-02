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

Templating in workflow tasks
----------------------------

When a workflow job is created or updated in Databricks by the launch task, member tasks have their declared ``template_fields`` rendered against the **launch task's** execution context (e.g. ``{{ ds }}``, ``{{ dag_run }}``, ``{{ params }}``).

Because the render context belongs to the ``<group_id>.launch`` task rather than individual member tasks:

- ``{{ ti }}``, ``{{ task }}``, and task-level ``params`` all refer to the launch task. ``ti.xcom_pull(...)`` only resolves XComs from tasks that finished before launch, and ``{{ params.x }}`` defined only on a member task raises ``UndefinedError``.
- ``XComArg`` references in member ``template_fields`` (other than ``workflow_run_metadata``) make the launch task wait for external producers, while ``XComArg`` references to other tasks in the same workflow are rejected.

Databricks dynamic value references (such as ``{{ job.parameters.x }}``, ``{{ tasks.y.values.z }}``, ``{{ task.name }}``, and ``{{ job.run_id }}``) in ``DatabricksTaskOperator.task_config`` and ``DatabricksNotebookOperator.notebook_params`` are auto-escaped and work as-is. Explicit ``{% raw %}...{% endraw %}`` blocks continue to work as before.

Legacy ``{{run_id}}`` (without spaces) inside a ``DatabricksWorkflowTaskGroup`` member is auto-escaped as a Databricks reference with a deprecation warning (prefer ``{{ task.run_id }}`` for the Databricks task run ID or ``{{ dag_run.run_id }}`` for the Airflow Dag run ID). ``{{ run_id }}`` with spaces renders as the Airflow Dag run ID because Databricks only resolves ``{{run_id}}`` without spaces. On standalone operators outside a workflow group, both ``{{run_id}}`` and ``{{ run_id }}`` render as the Airflow Dag run ID.

.. warning::
    There is one shared Databricks job definition per Dag (``<dag_id>.<group_id>``) that the launch task resets via ``reset_job`` on every run. Rendered member ``template_fields`` (as well as ``extra_job_params``) are written into that shared job definition. During backfills or when clearing an older run concurrently, a second launch task can call ``reset_job`` before the first run reaches ``run_now``, causing the first run to execute with the other run's rendered values. Prefer group-level ``notebook_params``, ``python_params``, ``jar_params``, or ``spark_submit_params`` on ``DatabricksWorkflowTaskGroup`` when possible, as those are passed per run in ``run_now`` without modifying the shared job definition.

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

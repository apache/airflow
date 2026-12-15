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



.. _howto/operator:TriggerDagRunOperator:

TriggerDagRunOperator
=======================

Use the :class:`~airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator` to trigger Dag from another Dag.

.. exampleinclude:: /../src/airflow/providers/standard/example_dags/example_trigger_controller_dag.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_trigger_dagrun]
    :end-before: [END howto_operator_trigger_dagrun]

Durable execution
-----------------

By default ``TriggerDagRunOperator`` saves the run id of the Dag run it triggers to the
:doc:`task state store <apache-airflow:core-concepts/task-state-store>` before it triggers the run. If the
worker crashes and the task is retried, the operator checks that run first:

* still queued or running, with ``wait_for_completion=True``: reconnects and keeps waiting on it, in the
  worker or deferred when ``deferrable=True``
* in one of ``allowed_states``, or in any state with ``wait_for_completion=False``: succeeds without
  triggering again
* in one of ``failed_states``, with ``wait_for_completion=True``: triggers a new run
* never created, because the crash came between the save and the trigger: triggers a run with the saved id

Clearing a task can keep the stored run id. On Airflow 3.3 every clear keeps it. On 3.4 only clearing
task instances through the UI or REST API discards it. When the id is kept and that run already
succeeded, the cleared task returns without triggering a new run. From Airflow 3.5, every clear
discards it by default. See :doc:`apache-airflow:core-concepts/resumable-tasks` for the clear paths,
and set ``durable=False`` if every clear must trigger a new run.

Set ``durable=False`` to trigger a new run on every try. Durable execution needs Airflow 3.3 or
later; on earlier versions the operator always triggers a new run.

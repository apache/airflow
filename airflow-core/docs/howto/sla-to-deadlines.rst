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

Migrating from SLA to Deadline Alerts
=====================================

Two Different Paradigms
-----------------------

While the goals of the **SLA** and **Deadline Alerts** features are very similar, they use two very different approaches.
This guide will lay out the major differences and help you decide on the best approach for your use case.

To begin with, we'll start by explaining the two approaches then go into how to find the right Deadline for your use case.

SLA
^^^

Each task has its own ``sla``. When the Dag file is processed, any task that has not succeeded by the scheduled
time of its Dag run plus its ``sla`` is recorded as an SLA miss, and the Dag's ``sla_miss_callback`` is called
with the tasks that missed.  Manually triggered Dag runs are not checked.

Deadline Alerts
^^^^^^^^^^^^^^^

When a Dag run is **created**, calculate and store (:ref:`DeadlineReference <built-in-deadline-references>` + interval).
The scheduler loop then checks periodically (default 5 seconds, set by ``scheduler_heartbeat_sec``) if any of those
times have passed then execute ``callback(**kwargs)``.

A Deadline Alert can be set on a Dag, for the Dag run as a whole, or on a task, like an SLA. The most direct
migration path is a task Deadline Alert with the ``DeadlineReference.DAGRUN_LOGICAL_DATE`` reference. Its callback
runs within ``scheduler_heartbeat_sec`` of the deadline.

Equivalent Example Dags
-----------------------

Below is a Dag using a 1-hour SLA, followed by an equivalent Dag using Deadline Alerts.

SLA Example
^^^^^^^^^^^

.. code-block:: python

  with DAG(
      "minimal_sla_example",
      default_args={"sla": timedelta(hours=1)},
      sla_miss_callback=SlackWebhookNotifier(
          text="SLA missed for {{ dag_run.dag_id }}",
      ),
  ):
      BashOperator(task_id="long_task", bash_command="sleep 3600")

Deadline Alerts Example
^^^^^^^^^^^^^^^^^^^^^^^

Setting the Deadline Alert in ``default_args`` gives each task its own deadline, as the SLA did. See
:ref:`task-deadline-alerts`.

.. code-block:: python

  with DAG(
      "minimal_deadline_example",
      default_args={
          "deadline": DeadlineAlert(
              reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
              interval=timedelta(hours=1),
              callback=AsyncCallback(
                  SlackWebhookNotifier,
                  kwargs={
                      "text": "Deadline missed for {{ deadline.task_id }} in {{ dag_run.dag_id }}",
                  },
              ),
          ),
      },
  ):
      BashOperator(task_id="long_task", bash_command="sleep 3600")

If you only need to know when the Dag run as a whole is late, set one Deadline Alert on the Dag instead:

.. code-block:: python

  with DAG(
      "minimal_dag_deadline_example",
      deadline=DeadlineAlert(
          reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
          interval=timedelta(hours=1),
          callback=AsyncCallback(
              SlackWebhookNotifier,
              kwargs={
                  "text": "Deadline missed for {{ dag_run.dag_id }}",
              },
          ),
      ),
  ):
      BashOperator(task_id="long_task", bash_command="sleep 3600")

Further Reading
---------------

For more details on the Deadline Alerts feature, see the :doc:`how-to guide </howto/deadline-alerts>`.

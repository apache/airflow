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

.. _howto/operator:Cross-Dag Dependencies:

Cross-Dag Dependencies
======================

When two Dags have dependency relationships, it is worth considering combining them into a single
Dag, which is usually simpler to understand. Airflow also offers better visual representation of
dependencies for tasks on the same Dag. However, it is sometimes not practical to put all related
tasks on the same Dag. For example:

- Two Dags may have different schedules. E.g. a weekly Dag may have tasks that depend on other tasks
  on a daily Dag.
- Different teams are responsible for different Dags, but these Dags have some cross-Dag
  dependencies.
- A task may depend on another task on the same Dag, but for a different ``logical_date``.
- Use ``execution_delta`` for tasks running at different times, like ``execution_delta=timedelta(hours=1)``
  to check against a task that runs 1 hour earlier.

``ExternalTaskSensor`` can be used to establish such dependencies across different Dags. When it is
used together with ``ExternalTaskMarker``, clearing dependent tasks can also happen across different
Dags.

ExternalTaskSensor
^^^^^^^^^^^^^^^^^^

Use the :class:`~airflow.providers.standard.sensors.external_task.ExternalTaskSensor` to make tasks on a Dag
wait for another task on a different Dag for a specific ``logical_date``.

ExternalTaskSensor also provide options to set if the Task on a remote Dag succeeded or failed
via ``allowed_states`` and ``failed_states`` parameters.

.. exampleinclude:: /../src/airflow/providers/standard/example_dags/example_external_task_marker_dag.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_external_task_sensor]
    :end-before: [END howto_operator_external_task_sensor]

Also for this action you can use sensor in the deferrable mode:

.. exampleinclude:: /../src/airflow/providers/standard/example_dags/example_external_task_parent_deferrable.py
    :language: python
    :dedent: 4
    :start-after: [START howto_external_task_async_sensor]
    :end-before: [END howto_external_task_async_sensor]

Choosing which run to wait for
------------------------------
By default, the sensor waits for the external Dag run with the same ``logical_date``. This can miss a run
that starts at the same time, because the schedule type decides the logical date. In Airflow 3, a cron string
uses the time of the run by default, and ``CronDataIntervalTimetable`` uses the start of the data interval.

If your Dag uses ``CronDataIntervalTimetable`` and the external Dag uses a cron string for the same time, use
``execution_date_fn`` to match the end of your data interval:

.. code-block:: python

    ExternalTaskSensor(
        task_id="wait_for_sales",
        external_dag_id="sales",
        external_task_id="done",
        execution_date_fn=lambda logical_date, data_interval_end: data_interval_end,
    )

The date returned must match the ``logical_date`` of the external run exactly. Do not use this example when
both Dags use the same ``CronDataIntervalTimetable`` schedule, because the sensor would wait for the next run
of the external Dag. Instead use the default behavior, which waits for the external Dag run with the same
``logical_date``.

ExternalTaskSensor with mapped tasks
------------------------------------
With ``external_task_ids``, a mapped task (dynamic task mapping) counts as done only when all of its map
indexes are in ``allowed_states``; map indexes left ``removed`` by a rerun with fewer items are ignored.
One map index in ``failed_states`` or ``skipped_states`` is enough to fail or skip the sensor.
On Airflow 2 the sensor still counts task instances, so there a mapped task is not handled this way.

ExternalTaskSensor with task_group dependency
---------------------------------------------
In Addition, we can also use the :class:`~airflow.providers.standard.sensors.external_task.ExternalTaskSensor` to make tasks on a Dag
wait for another ``task_group`` on a different Dag for a specific ``logical_date``.

.. exampleinclude:: /../src/airflow/providers/standard/example_dags/example_external_task_marker_dag.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_external_task_sensor_with_task_group]
    :end-before: [END howto_operator_external_task_sensor_with_task_group]

On Airflow 3 the sensor fails or skips as soon as any task instance of the group is in ``failed_states`` or
``skipped_states``, and succeeds when all of them are in ``allowed_states``; map indexes left ``removed`` by
a rerun with fewer items are ignored, the same as with ``external_task_ids``.


ExternalTaskMarker
^^^^^^^^^^^^^^^^^^
If it is desirable that whenever ``parent_task`` on ``parent_dag`` is cleared, ``child_task1``
on ``child_dag`` for a specific ``logical_date`` should also be cleared, ``ExternalTaskMarker``
should be used. Note that ``child_task1`` will only be cleared if "Recursive" is selected when the
user clears ``parent_task``.

.. exampleinclude:: /../src/airflow/providers/standard/example_dags/example_external_task_marker_dag.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_external_task_marker]
    :end-before: [END howto_operator_external_task_marker]

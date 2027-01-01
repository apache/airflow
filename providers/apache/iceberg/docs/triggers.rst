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

Apache Iceberg Triggers
=======================

.. _howto/trigger:IcebergTableSnapshotTrigger:

IcebergTableSnapshotTrigger
---------------------------

The ``IcebergTableSnapshotTrigger`` fires an event each time an Iceberg table gets a new snapshot, that is,
after each commit to the table. Use it with an :class:`~airflow.sdk.AssetWatcher` to run a Dag when a table
changes, instead of on a fixed schedule. Asset watchers need Airflow 3.0 or later; see
:doc:`apache-airflow:authoring-and-scheduling/event-scheduling`.

The trigger polls the table through the :ref:`Iceberg connection <howto/connection:iceberg>` every
``poll_interval`` seconds (60 by default) and compares the snapshot that the watched branch points to with
the last snapshot it reported.

.. exampleinclude:: /../tests/system/apache/iceberg/example_iceberg_table_snapshot_watcher.py
    :language: python
    :start-after: [START howto_trigger_iceberg_table_snapshot]
    :end-before: [END howto_trigger_iceberg_table_snapshot]

For parameter definitions take a look at
:class:`~airflow.providers.apache.iceberg.triggers.iceberg.IcebergTableSnapshotTrigger`.

Event contents
""""""""""""""

Each event carries:

* ``table``: the watched table, as ``namespace.table``.
* ``branch``: the watched branch or tag.
* ``snapshot_id``: the snapshot the branch points to now.
* ``previous_snapshot_id``: the snapshot reported before it, or ``None`` for the first event.

With both snapshot IDs, a task can read only the changes between them instead of the whole table.

Behavior to know
""""""""""""""""

* **First event.** Unless ``last_seen_snapshot_id`` is set, the trigger reports the table's current snapshot
  as soon as it starts, so the Dag runs once for the table as it is. Set ``last_seen_snapshot_id`` to a
  snapshot that was already processed to skip that run.
* **Missing tables and branches.** If the table, its namespace or the branch doesn't exist yet, the trigger
  keeps polling and logs the reason once, instead of failing. A misspelled table name therefore shows up in
  the trigger logs, not as an error.
* **Restarts.** On Airflow 3.3 or later, the trigger stores the last reported snapshot in the
  :doc:`asset state store <apache-airflow:core-concepts/asset-state-store>`, so a triggerer restart doesn't
  report the same snapshot again. On earlier versions, or when several assets share the same trigger, nothing
  is stored: after a restart the trigger starts again from ``last_seen_snapshot_id``, so it can report the
  current snapshot a second time. A task that must not run twice for one commit should check ``snapshot_id``.
* **Shared triggers.** Airflow runs one trigger for identical trigger arguments. If two assets watch the same
  table with the same arguments, they share one trigger, and the trigger logs a warning that it can't store
  the last reported snapshot.

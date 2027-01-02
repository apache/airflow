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

.. _howto/operator:DatabricksDeltaTableVersionSensor:

DatabricksDeltaTableVersionSensor
=================================

Use the :class:`~airflow.providers.databricks.sensors.databricks_delta_table.DatabricksDeltaTableVersionSensor`
to monitor a Delta table in Databricks and detect new commit versions. When a newer version is observed,
the sensor succeeds, pushes provenance metadata to XCom, and optionally emits an Airflow Asset event.


Using the Sensor
----------------

The sensor requires a target Delta table and a Databricks SQL endpoint.

To identify the table, specify either:

* ``table_name`` - String representing the 1-, 2-, or 3-part Delta table name (``table``, ``schema.table``, or ``catalog.schema.table``).
* ``unity_table`` - An instance of :class:`~airflow.providers.databricks.assets.databricks.UnityTableIdentity`. When provided without explicit ``outlets``, the sensor automatically registers the corresponding Unity Catalog asset (``databricks://<host>/<catalog>/<schema>/<table>``) as an outlet.

To connect to Databricks SQL, specify either ``sql_warehouse_name`` or ``http_path``.

Other parameters, such as connection credentials and timeout configuration, are documented in the class reference.

.. warning::

    Each sensor check executes a SQL query (``DESCRIBE HISTORY``) against the Databricks SQL warehouse.
    This also applies in deferrable mode where the trigger queries the warehouse periodically.
    If ``poke_interval`` is shorter than the warehouse auto-stop interval, recurring queries
    may prevent the warehouse from stopping and keep it running continuously, incurring additional cost.
    Users should choose ``poke_interval`` and warehouse auto-stop settings accordingly.


Waiting for a new version
-------------------------

By default, omitting ``baseline_version`` and ``target_version`` enrolls the table by capturing its current version on the first check and waiting for subsequent commits. You can also specify an explicit ``baseline_version`` to succeed when the table's version is strictly greater:

.. note::

    When running with ``mode="reschedule"``, an explicit ``baseline_version`` or ``target_version``
    must be specified. Omitting both is not supported in reschedule mode because the sensor task is
    reconstructed between reschedules, which loses in-memory baseline enrollment and re-captures the
    current version on every poke. If you want the sensor to automatically enroll the current version
    on the first check, use ``mode="poke"`` or ``deferrable=True``.

Maintenance operations such as ``OPTIMIZE``, ``VACUUM START``, and ``VACUUM END`` do not alter table data and are automatically skipped when inspecting commit history.

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_delta_sensor.py
    :language: python
    :start-after: [START howto_delta_sensor_baseline]
    :end-before: [END howto_delta_sensor_baseline]

Waiting for a target version
----------------------------

To wait until the table reaches or exceeds a target Delta version, set ``target_version``:

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_delta_sensor.py
    :language: python
    :start-after: [START howto_delta_sensor_target]
    :end-before: [END howto_delta_sensor_target]

Using the observed version downstream
-------------------------------------

When a new version is detected, the sensor pushes metadata to XCom under the key ``delta_table_version``, including ``version``, ``timestamp``, ``operation``, and ``table_identity``. If multiple commits occurred between polling checks, the sensor observes and reports the latest relevant non-maintenance commit.

Downstream tasks requiring reproducible reads should pin their queries to the observed version using ``VERSION AS OF``:

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_delta_sensor.py
    :language: python
    :start-after: [START howto_delta_sensor_pinned_read]
    :end-before: [END howto_delta_sensor_pinned_read]

When an outlet asset is configured or inferred from ``unity_table``, the sensor also attaches the observed version and table identity to the asset event extra metadata.


Deferrable mode
---------------

To avoid consuming worker slots while polling, run the sensor in deferrable mode by setting ``deferrable=True`` (or globally via ``operators.default_deferrable``). The sensor yields execution to the triggerer until a newer version is observed.


Continuous external asset events
--------------------------------

Use this sensor when waiting for a Delta table version inside an existing Dag run.
To publish asset events continuously from a scheduled Dag, use
:ref:`howto/operator:DatabricksDeltaTableVersionProducerOperator`.

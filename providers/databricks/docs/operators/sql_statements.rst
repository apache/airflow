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

.. _howto/operator:DatabricksSQLStatementsOperator:


DatabricksSQLStatementsOperator
===============================

Use the :class:`~airflow.providers.databricks.operators.databricks.DatabricksSQLStatementsOperator` to submit a
Databricks SQL Statement to Databricks using the
`Databricks SQL Statement Execution API <https://docs.databricks.com/api/workspace/statementexecution>`_.


Using the Operator
------------------

The ``DatabricksSQLStatementsOperator`` submits SQL statements to Databricks using the
`/api/2.0/sql/statements/ <https://docs.databricks.com/api/workspace/statementexecution/executestatement>`_ endpoint.
It supports configurable execution parameters such as warehouse selection, catalog, schema, and parameterized queries.
The operator can either synchronously poll for query completion or run in a deferrable mode for improved efficiency.

The only required parameters for using the operator are:

* ``statement`` - The SQL statement to execute. The statement can optionally be parameterized, see parameters.
* ``warehouse_id`` - Warehouse upon which to execute a statement.

All other parameters are optional and described in the documentation for ``DatabricksSQLStatementsOperator`` including
but not limited to:

* ``catalog``
* ``schema``
* ``parameters``
* ``query_tags``
* ``include_airflow_query_tags`` - When ``True`` (default), Airflow context metadata
  (``dag_id``, ``task_id``, ``run_id``, ``try_number``, ``map_index``) is merged into
  ``query_tags`` automatically. Set to ``False`` to suppress these automatic tags.

The ``statement`` and nested ``parameters`` values support Jinja templating. Use SQL parameter
markers such as ``:run_date`` to bind values rendered from the Airflow context.

Examples
--------

An example usage of the ``DatabricksSQLStatementsOperator`` is as follows:

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks.py
    :language: python
    :start-after: [START howto_operator_sql_statements]
    :end-before: [END howto_operator_sql_statements]

The following example uses templated SQL and bound parameters:

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_sql_statement_parameters.py
    :language: python
    :start-after: [START howto_operator_sql_statement_parameters]
    :end-before: [END howto_operator_sql_statement_parameters]

Explicit assets
---------------

Use ``outlets`` to declare the Unity Catalog tables that the SQL statement writes to,
using :class:`~airflow.providers.databricks.assets.databricks.UnityTableIdentity`::

    from airflow.providers.databricks.assets.databricks import UnityTableIdentity

    table = UnityTableIdentity(
        host="my-workspace.cloud.databricks.com",
        catalog="main",
        schema="default",
        table="my_airflow_table",
    )

    DatabricksSQLStatementsOperator(
        task_id="sql_statement",
        statement="insert into main.default.my_airflow_table values (3, 'test 3')",
        warehouse_id=WAREHOUSE_ID,
        outlets=[table.to_asset()],
    )

An outlet is a declared output asset. It does not by itself verify that the
declared table was changed.

When ``wait_for_termination=False``, successful task completion means that the
SQL statement was submitted successfully. The resulting asset event does not
confirm that the table was refreshed. A warning is emitted when outlets are
configured with ``wait_for_termination=False``.

With synchronous or deferrable execution, task success follows successful remote
completion. A declared outlet does not prove that a new Delta commit was written.
If downstream tasks need the table to be ready, use ``wait_for_termination=True``
or ``DatabricksSqlSensor``. Remote failure or cancellation does not produce a
successful outlet event.

Mapped tasks and templated names
--------------------------------

``outlets`` is not a templated field, so the asset is fixed when the Dag is parsed.
Each successful mapped task instance emits an event for that same asset. The
operator does not read table names from rendered SQL.

.. _howto/sensor:DatabricksSQLStatementsSensor:

DatabricksSQLStatementsSensor
===============================

Use the :class:`~airflow.providers.databricks.sensors.databricks.DatabricksSQLStatementsSensor` to either submit a
Databricks SQL Statement to Databricks using the
`Databricks SQL Statement Execution API <https://docs.databricks.com/api/workspace/statementexecution>`_, or pass
a Statement ID to the Sensor and await for the query to terminate execution.


Using the Sensor
------------------

The ``DatabricksSQLStatementsSensor`` does one of two things. The Sensor can submit SQL statements to Databricks using
the `/api/2.0/sql/statements/ <https://docs.databricks.com/api/workspace/statementexecution/executestatement>`_
endpoint. However, the Sensor can also take the Statement ID of an already-submitted SQL Statement and handle the
response to that execution.

It supports configurable execution parameters such as warehouse selection, catalog, schema, and parameterized queries.
The operator can either synchronously poll for query completion or run in a deferrable mode for improved efficiency.
When polling synchronously, the Sensor checks the statement every ``poke_interval`` seconds (``polling_period_seconds``
only applies with ``deferrable=True``) and cancels the statement if it does not finish within ``timeout``. With
``deferrable=False`` and ``wait_for_termination=True``, ``mode="reschedule"`` is only supported with ``statement_id``:
with ``statement``, each reschedule would submit the statement again, so the Sensor raises an error instead.

The only required parameters for using the Sensor are:

* One of ``statement`` or ``statement_id`` - The SQL statement to execute. The statement can optionally be
  parameterized, see parameters.
* ``warehouse_id`` - Warehouse upon which to execute a statement.

All other parameters are optional and described in the documentation for ``DatabricksSQLStatementsSensor`` including
but not limited to:

* ``catalog``
* ``schema``
* ``parameters``
* ``query_tags``
* ``include_airflow_query_tags`` - When ``True`` (default), Airflow context metadata
  (``dag_id``, ``task_id``, ``run_id``, ``try_number``, ``map_index``) is merged into
  ``query_tags`` automatically. Set to ``False`` to suppress these automatic tags.

Examples
--------

An example usage of the ``DatabricksSQLStatementsSensor`` is as follows:

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_sensors.py
    :language: python
    :start-after: [START howto_sensor_databricks_sql_statement]
    :end-before: [END howto_sensor_databricks_sql_statement]

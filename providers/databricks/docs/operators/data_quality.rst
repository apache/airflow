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

.. _howto/operator:DatabricksDataQualityRefreshOperator:

Refresh data profiling metrics
==============================

Use :class:`~airflow.providers.databricks.operators.data_quality.DatabricksDataQualityRefreshOperator`
after loading a Unity Catalog table to refresh its existing data profiling monitor. The operator
calls `Create a refresh <https://docs.databricks.com/api/data-quality/v1/create-refresh>`_ and,
when waiting, uses the returned ID to `get that refresh <https://docs.databricks.com/api/data-quality/v1/get-refresh>`_.

Pass the three-level table name as ``table_name``. The operator resolves its Unity Catalog ID
using the :ref:`Databricks connection <howto/connection:databricks>`. Both ``table_name`` and
``databricks_conn_id`` support templating. Use a connection to the workspace where the monitor
was created. For table-level access, grant the connection identity ``USE CATALOG`` on the parent
catalog, ``USE SCHEMA`` on the parent schema, and ``SELECT`` and ``MANAGE`` on the table.
The Databricks API references above also list the catalog- and schema-level alternatives.

To run the example Dag, set ``DATA_QUALITY_TABLE_NAME`` to the three-level name of your monitored table.
The example assigns that name to ``TABLE_NAME``.

.. exampleinclude:: /../../databricks/tests/system/databricks/example_databricks_data_quality.py
    :language: python
    :start-after: [START howto_operator_databricks_data_quality_refresh]
    :end-before: [END howto_operator_databricks_data_quality_refresh]

The task waits for the submitted refresh to succeed. Set ``deferrable=True`` to release the worker
while waiting. The default comes from ``[operators] default_deferrable``. Failed, canceled,
and unrecognized states fail the task. A successful refresh means the monitor computed the metrics.
A downstream task can evaluate those metrics against your quality thresholds. ``polling_period_seconds`` defaults to 30 seconds.
``timeout`` defaults to 3600 seconds and bounds the wait after submission, including status requests,
retries and sleeps. A timeout leaves the remote refresh running.

If the workspace requires a proxy, set the ``proxies`` extra on the :ref:`Databricks connection <howto/connection:databricks>`.
Polling uses this setting in both the worker and the triggerer, even when ``HTTPS_PROXY`` is set in the environment.

Set ``wait_for_termination=False`` to return after submission. Both modes return the submitted
``refresh_id`` through XCom. The refresh processes data already available in the table; it does
not force pending inference logs to arrive.

Table and status reads allow three HTTP attempts by default. Configure read attempts and backoff with
``databricks_retry_limit`` and ``databricks_retry_delay``. Deferred polling also accepts Airflow-serializable
``databricks_retry_args``. Refresh submission uses one HTTP attempt.

On Airflow 3.3 and later, durable execution saves the table and refresh IDs before waiting.
A retry reconnects to an active refresh and returns the saved ID if the refresh already succeeded.
A failed, canceled or missing refresh can be submitted again. If Databricks reports
``MONITOR_REFRESH_STATE_UNKNOWN``, the try fails and the saved ID is available for the next retry.

On Airflow versions before 3.3, each retry can submit another refresh. On newer versions,
this can also happen if you set ``durable=False`` or clear the saved task state. If the worker loses
the submission response or stops before saving the IDs, even a durable retry can submit again.
The example sets ``retries=0`` to avoid automatic task retries in that case.

If Airflow calls the worker's ``on_kill`` hook while it is polling, it requests cancellation of that
refresh. Clearing a deferred task or reaching the wait timeout can leave the remote refresh running.

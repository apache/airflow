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

.. _howto/operator:TrinoOperator:

Connect to Trino using SQLExecuteQueryOperator
==============================================

Use the :class:`SQLExecuteQueryOperator <airflow.providers.common.sql.operators.sql>` to execute
SQL commands in a `Trino <https://trino.io/>`__ query engine.

.. warning::
   TrinoOperator is deprecated in favor of SQLExecuteQueryOperator. If you are using TrinoOperator you should migrate as soon as possible.


Using the Operator
^^^^^^^^^^^^^^^^^^

Use the ``trino_conn_id`` argument to connect to your Trino instance

An example usage of the SQLExecuteQueryOperator to connect to Trino is as follows:

.. exampleinclude:: /../../trino/tests/system/trino/example_trino.py
    :language: python
    :start-after: [START howto_operator_trino]
    :end-before: [END howto_operator_trino]

.. note::

  This Operator can be used to run any syntactically correct Trino query, and multiple queries can be
  passed either using a ``list`` or a ``string``

Tracking running queries
^^^^^^^^^^^^^^^^^^^^^^^^

The Trino hook logs ``Trino query URL: <URL>`` at INFO level as soon as Trino accepts a
query, before waiting for results. This includes ``SELECT``, ``INSERT`` and
``CREATE TABLE AS SELECT`` statements, including parameterized statements. Each query
URL is logged once; polling and client-generated helper statements do not add entries.
The URL remains in the task log if a later response reports a query failure.

This behavior is enabled by default and also applies to existing subclasses of
``TrinoHook`` that use its connections. To disable SQL and query URL logging, pass
``hook_params={"log_sql": False}`` to ``SQLExecuteQueryOperator`` or ``log_sql=False``
when constructing the hook.

The URL comes from the server's ``infoUri`` response field, exposed as
``cursor.info_uri`` by the Trino client. If no URL is available, execution continues
without a query URL log entry. Whether the URL is reachable and which authentication
it requires depend on your Trino deployment. Logging the URL does not change when
execution returns or how results are fetched or queries are cancelled.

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

.. _howto/operator:IoTDBOperator:

IoTDBOperator
=============

Use :class:`~airflow.providers.apache.iotdb.operators.iotdb.IoTDBOperator` to execute SQL
statements against `Apache IoTDB <https://iotdb.apache.org/>`__.

The operator accepts a single SQL statement or a list of statements. Query statements return
their rows from ``execute`` (and therefore to XCom); non-query statements return ``None``.
When a list contains multiple query statements, the rows of the last query are returned.

Extra hook options such as TLS certificate paths can be passed with ``hook_params``, for example
``hook_params={"ca_certs": "/path/ca.pem"}``.

.. note::

    The operator uses the official ``apache-iotdb`` Python client. The connection defaults to
    the Table model; set ``sql_dialect`` in the connection Extra (or in the operator) to
    ``tree`` for Tree model SQL.

.. exampleinclude:: /../tests/system/apache/iotdb/example_iotdb.py
   :language: python
   :start-after: [START howto_operator_iotdb]
   :end-before: [END howto_operator_iotdb]

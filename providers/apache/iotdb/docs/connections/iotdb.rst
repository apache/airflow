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

.. _howto/connection:iotdb:

Apache IoTDB Connection
=======================

The Apache IoTDB connection type connects to IoTDB DataNodes through the official
`apache-iotdb <https://pypi.org/project/apache-iotdb/>`__ Python client.

Default Connection IDs
----------------------

All hooks and operators for Apache IoTDB use ``iotdb_default`` by default.

Configuring the Connection
--------------------------

Host (required)
    Hostname or IP address of the IoTDB DataNode.

Port (required)
    Thrift RPC port of the IoTDB DataNode. Defaults to ``6667``.

Login (required)
    IoTDB username. Defaults to ``root``.

Password (required)
    IoTDB user password. Defaults to ``root``.

Database (Schema field)
    The database used by the session. Required for Table model queries when the
    SQL statements use unqualified table names.

Extra (optional)
    Specify additional parameters as a JSON dictionary:

    * ``sql_dialect`` *(str, default: ``table``)*: SQL dialect used by the session.
      Supported values are ``table`` and ``tree``.
    * ``fetch_size`` *(int, default: ``5000``)*: Number of rows fetched per round trip.
    * ``time_zone`` *(str)*: Time zone used by the client when parsing timestamp values.
    * ``node_urls`` *(list of str)*: DataNode endpoints in ``host:port`` form. When set,
      ``host`` and ``port`` are ignored.
    * ``use_ssl`` *(bool, default: ``false``)*: Enable TLS for the Thrift connection.
    * ``enable_compression`` *(bool, default: ``false``)*: Enable RPC compression.
    * ``enable_redirection`` *(bool, default: ``true``)*: Follow DataNode redirection.
    * ``connection_timeout_in_ms`` *(int)*: Connection timeout in milliseconds.

    TLS certificate and private key file paths are hook arguments rather than Connection
    fields: ``ca_certs``, ``client_cert`` and ``client_key``. This keeps file paths out of
    the Connection editor's control.

URI format example
^^^^^^^^^^^^^^^^^^

.. code-block:: bash

    export AIRFLOW_CONN_IOTDB_DEFAULT='iotdb://root:root@localhost:6667/my_database'

JSON format example
^^^^^^^^^^^^^^^^^^^

.. code-block:: bash

    export AIRFLOW_CONN_IOTDB_DEFAULT='{
        "conn_type": "iotdb",
        "host": "localhost",
        "port": 6667,
        "login": "root",
        "password": "root",
        "schema": "my_database",
        "extra": {
            "sql_dialect": "table",
            "fetch_size": 5000,
            "time_zone": "Asia/Shanghai"
        }
    }'

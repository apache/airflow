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



.. _howto/connection:hive_cli:

Hive CLI Connection
===================

The Hive CLI connection type enables the Hive CLI Integrations.

Authenticating to Hive CLI
--------------------------

There are two ways to connect to Hive using Airflow.

1. Use the `Hive Beeline
   <https://docs.cloudera.com/HDPDocuments/HDP2/HDP-2.1.5/bk_dataintegration/content/ch_using-hive-clients-examples.html>`_.
   i.e. make a JDBC connection string with host, port, and schema. Optionally you can connect with a proxy user, and specify a login and password.

2. Use the `Hive CLI
   <https://docs.cloudera.com/HDPDocuments/HDP3/HDP-3.1.4/starting-hive/content/hive_start_a_command_line_query_locally.html>`_.
   i.e. specify Hive CLI params in the extras field.

Only one authorization method can be used at a time. If you need to manage multiple credentials or keys then you should
configure multiple connections.

Default Connection IDs
----------------------

All hooks and operators related to Hive_CLI use ``hive_cli_default`` by default.

Configuring the Connection
--------------------------

Login (optional)
    Specify your username for a proxy user or for the Beeline CLI.

Password (optional)
    Specify your Beeline CLI password. It is passed to Beeline on its standard input, with
    ``-w /dev/stdin`` (Beeline 1.2.0 or later). Beeline removes spaces, tabs and newlines at both ends of it.
    If the ``hive_cli_params`` argument of ``HiveCliHook`` or ``HiveOperator`` contains ``-w``, the file named
    there is used instead.

Host (optional)
    Specify your JDBC Hive host that is used for Hive Beeline.

Port (optional)
    Specify your JDBC Hive port that is used for Hive Beeline.

Schema (optional)
    Specify your JDBC Hive database that you want to connect to with Beeline
    or specify a schema for an HQL statement to run with the Hive CLI.

Use Beeline (optional)
    Specify as ``True`` if using the Beeline CLI. Default is ``False``.

Proxy User (optional)
    Specify a proxy user to run HQL code as this user.

Principal (optional)
    Specify the JDBC Hive principal to be used with Hive Beeline.

High Availability (optional)
    Specify as ``True`` if you want to connect to a Hive installation running in high
    availability mode. Specify host accordingly.

Ssl (optional)
    Specify as ``True`` to enable SSL for your high availability connection.

Zoo Keeper Namespace (optional)
    Zoo keeper namespace for high availability.

Additional JDBC Parameters
--------------------------

Dag authors can pass additional Beeline JDBC URL parameters to ``HiveCliHook`` or ``HiveOperator``
with the ``jdbc_params`` argument:

.. code-block:: python

   HiveCliHook(
       jdbc_params={
           "transportMode": "http",
           "sslTrustStore": "/opt/hive/truststore.jks",
       }
   )

These parameters are appended to the Beeline JDBC URL. Parameter names must match
``^[A-Za-z]([A-Za-z0-9._-]*[A-Za-z0-9])?$`` (start with a letter, contain only letters, digits,
dots, underscores, or hyphens, and not end in a separator). Values must be strings. Empty strings
are ignored; semicolons are rejected.

Do not put secrets such as ``trustStorePassword`` in ``jdbc_params`` or ``hive_cli_params``: both are part of the
Beeline command line, which is logged and which other users of the worker host can read in the process list. Only
the Password field of the connection is kept out of it.

``jdbc_params`` can only be set through ``HiveCliHook`` or ``HiveOperator``; arbitrary JDBC
parameters are not read from connection extras.


When specifying the connection in environment variable you should specify
it using URI syntax.

Note that all components of the URI should be URL-encoded.

For example:

.. code-block:: bash

   export AIRFLOW_CONN_HIVE_CLI_DEFAULT='hive-cli://beeline-username:beeline-password@jdbc-hive-host:80/hive-database?hive_cli_params=params&use_beeline=True&auth=noSasl&principal=hive%2F_HOST%40EXAMPLE.COM'

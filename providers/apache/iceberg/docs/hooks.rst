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

Apache Iceberg Hooks
====================

.. _howto/hook:IcebergHook:

IcebergHook
-----------

The ``IcebergHook`` connects to an Iceberg catalog through `pyiceberg <https://py.iceberg.apache.org/>`__.
It reads catalog metadata, such as namespaces, tables, schemas, partition specs and snapshots, and it can
fetch OAuth2 tokens for engines that read the tables themselves, such as Spark, Trino and Flink.

The hook uses the :ref:`Iceberg connection <howto/connection:iceberg>`, ``iceberg_default`` by default.
It builds the catalog from the connection as follows:

* The connection's Catalog URI (host) becomes the catalog ``uri``.
* Every key in the connection's extra is passed to ``pyiceberg.catalog.load_catalog()`` as a catalog property.
* The catalog ``type`` defaults to ``rest``. Set ``type`` in the extra to use another catalog that pyiceberg
  supports, such as ``glue``.
* For a REST catalog, the Client ID and Client Secret are sent as the OAuth2 ``credential``. Set both or
  neither; the hook logs a warning if only one is set.

For parameter definitions take a look at :class:`~airflow.providers.apache.iceberg.hooks.iceberg.IcebergHook`.

Reading catalog metadata
""""""""""""""""""""""""

Table names are fully qualified as ``namespace.table``. The hook offers these methods:

* ``list_namespaces()`` returns the namespace names in the catalog.
* ``list_tables(namespace)`` returns the fully qualified names of the tables in a namespace.
* ``table_exists(table_name)`` checks whether a table exists.
* ``load_table(table_name)`` returns the ``pyiceberg.table.Table``, for anything the other methods don't cover,
  such as scanning the table.
* ``get_table_schema(table_name)`` returns each column's ``name`` and ``type``, in the same shape as
  ``DbApiHook.get_table_schema()``.
* ``get_partition_spec(table_name)`` returns each partition ``field`` and its ``transform``.
* ``get_table_properties(table_name)`` returns the table properties, such as the format version and write settings.
* ``get_snapshots(table_name, limit=10)`` returns the most recent snapshots, newest first.

``get_conn()`` returns the ``pyiceberg.catalog.Catalog`` itself. The hook creates the catalog on first use and
reuses it after that.

For example, a task can check that a table exists and read its schema:

.. code-block:: python

    from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook
    from airflow.sdk import task


    @task
    def describe_orders():
        hook = IcebergHook(iceberg_conn_id="iceberg_default")
        if not hook.table_exists("sales.orders"):
            raise ValueError("Table sales.orders does not exist")
        return hook.get_table_schema("sales.orders")

Passing a token to another engine
"""""""""""""""""""""""""""""""""

``get_token()`` requests a short-lived OAuth2 access token from the catalog's ``oauth/tokens`` endpoint, using
the connection's Client ID and Client Secret. ``get_token_macro()`` returns a Jinja template that calls
``get_token()`` when the task's fields are rendered, so the token is fetched when the task runs and not when
the Dag file is parsed.

.. exampleinclude:: /../tests/system/apache/iceberg/example_iceberg.py
    :language: python
    :start-after: [START howto_hook_iceberg_token_macro]
    :end-before: [END howto_hook_iceberg_token_macro]

The macro can then be used in any templated field, for example to pass the token as an environment variable:

.. exampleinclude:: /../tests/system/apache/iceberg/example_iceberg.py
    :language: python
    :dedent: 4
    :start-after: [START howto_hook_iceberg_token_env]
    :end-before: [END howto_hook_iceberg_token_env]

Reference
"""""""""

For further information, look at the `pyiceberg catalog documentation <https://py.iceberg.apache.org/configuration/>`__.

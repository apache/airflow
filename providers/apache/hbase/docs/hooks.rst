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

HBase Hooks
===========

The HBase provider exposes two hooks:

- :class:`~airflow.providers.apache.hbase.hooks.hbase.HBaseThriftHook` -
  Thrift2 protocol for table operations.
- :class:`~airflow.providers.apache.hbase.hooks.hbase_cli.HBaseCLIHook` -
  CLI-based hook for administrative backup/restore workflows.

Both hooks register under the ``hbase`` connection type.

HBaseThriftHook
---------------

Uses the Apache Thrift2 binary protocol to communicate with a running
``HBase Thrift2`` server. Supports:

* **CRUD operations**: ``put_row``, ``get_row``, ``delete_row``
* **Scan operations**: ``scan_table`` with optional start/stop rows, column filters, and row limits
* **Batch operations**: ``batch_put_rows``, ``batch_get_rows``, ``batch_delete_rows``
* **Table administration**: ``create_table``, ``delete_table``, ``table_exists``
* **Connectivity check**: ``test_connection``, used by the Airflow *Test connection* UI and
  ``airflow connections test`` CLI command

The Thrift client decodes row keys, column families and qualifiers as UTF-8.
Reading rows with non-UTF-8 keys or column names raises ``UnicodeDecodeError``.

``scan_table`` returns at most 100 rows by default. Pass a different positive
``limit`` to change the maximum, or ``None`` to read without a row limit. An
unlimited scan collects all matching rows in memory.

``create_table`` accepts a configuration dictionary for each column family.
Supported keys are ``max_versions`` (positive integer), ``min_versions``
(non-negative integer), ``time_to_live`` (positive integer in seconds) and
``compression_type`` (one of ``LZO``, ``GZ``, ``NONE``, ``SNAPPY``, ``LZ4``,
``BZIP2``, or ``ZSTD``). Numeric values must fit in a signed 32-bit integer.
Compression codec availability depends on the HBase cluster; the server rejects
unavailable codecs. An empty dictionary uses HBase defaults; unknown settings are rejected.

``batch_put_rows`` and ``batch_delete_rows`` accept ``batch_delay``: the pause
in seconds after each chunk. The default is ``0.1``; set it to ``0`` to disable the pause.

``batch_put_rows`` accepts dictionaries with ``row_key`` or ``(row_key, data)``
tuples. It raises ``ValueError`` for an invalid row format before sending any chunks.

``batch_put_rows`` also accepts ``chunk_size_warning_threshold``. If the total
length of row string representations exceeds this threshold (default: 67,108,864
characters), the hook logs a warning and still sends the chunk.

``batch_get_rows`` returns one ``(row_key, data)`` tuple per requested key, in
request order, including repeated keys. ``data`` maps column names to
values, or is ``None`` if no columns are visible (for example, the row is
missing or the column filter matches nothing).

**Connection mode**

The hook uses either a single persistent connection (the default) or a
connection pool for high-throughput scenarios.

To enable the connection pool, set ``connection_pool.enabled: true`` in the
connection extra.

Hooks with the same connection ID share a pool within a process. Calling
``close()`` on a pooled hook releases its reference without closing the shared
pool; idle connections may remain open until normal process shutdown. Pool
settings are taken when the pool is first created and remain in effect for the
life of that pool.

Thrift ``TIOError`` and ``TIllegalArgument`` exceptions during operations are raised as ``RuntimeError``;
the original exception is available as ``__cause__``

**Code example**

.. code-block:: python

    from airflow.providers.apache.hbase.hooks.hbase import HBaseThriftHook

    hook = HBaseThriftHook(hbase_conn_id="hbase_default")
    hook.put_row("my_table", "row_key_1", {"cf1:col1": "value1"})
    result = hook.get_row("my_table", "row_key_1")

HBaseCLIHook
------------

Executes HBase CLI commands on the worker host for administrative operations.
Designed for backup/restore workflows that require direct HBase shell access.

* **Backup set management**: ``create_backup_set``, ``list_backup_sets``
* **Backup operations**: ``create_full_backup``, ``create_incremental_backup``
* **Restore operations**: ``restore_backup``
* **History/describe**: ``get_backup_history``, ``describe_backup``
* **Arbitrary commands**: ``execute_command`` for any HBase CLI command
* **Lifecycle**: ``on_kill`` — terminates a running backup/restore process when
  the task is killed by Airflow

**Prerequisites**

* HBase CLI tools installed on the worker. The binary name defaults to ``hbase``
  and can be overridden via the ``hbase_cmd`` constructor parameter or the
  ``HBASE_CMD`` environment variable.
* Java runtime (``java_home`` parameter or ``JAVA_HOME`` env)
* HBase installation directory (``hbase_home`` parameter or ``HBASE_HOME`` env)

**Code example**

.. code-block:: python

    from airflow.providers.apache.hbase.hooks.hbase_cli import HBaseCLIHook

    hook = HBaseCLIHook(
        hbase_conn_id="hbase_default",
        java_home="/usr/lib/jvm/java",
        hbase_home="/usr/lib/hbase",
    )
    hook.create_backup_set("my_set", ["table1", "table2"])
    output = hook.create_full_backup(backup_root="hdfs:///hbase/backup")

When to use hooks directly
---------------------------

Most users interact with the hooks indirectly through operators and sensors.
Use hooks directly when you need:

* Ad-hoc queries inside ``PythonOperator`` callables
* Custom logic that doesn't map to a pre-built operator
* Backups or restores with dynamic parameters computed at runtime

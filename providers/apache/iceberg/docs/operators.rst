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

Iceberg Operators
=================

.. _howto/operator:IcebergWriteOperator:

IcebergWriteOperator
--------------------

Use :class:`~airflow.providers.apache.iceberg.operators.iceberg.IcebergWriteOperator` to write
Parquet, CSV or newline-delimited JSON files from any object storage that
:class:`~airflow.sdk.ObjectStoragePath` supports (S3, GCS, Azure, local files and others) into an
Iceberg table. The files are read with ``pyarrow`` and committed with ``pyiceberg`` inside the worker,
so no Spark, Trino or other query engine is needed.

Only a summary is pushed to XCom::

    {"rows_written": 3, "snapshot_id": 6912394827364829163, "table": "landing.transactions"}

The example below replaces one ``booking_date`` per run, so clearing and rerunning the task writes the
same slice again instead of duplicating it:

.. exampleinclude:: /../tests/system/apache/iceberg/example_iceberg_write.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_iceberg_write]
    :end-before: [END howto_operator_iceberg_write]

Write modes
"""""""""""

``append`` (default)
    Adds the rows in a new snapshot.

``overwrite``
    Replaces the rows matching ``overwrite_filter`` with the new rows in one commit. The filter uses
    pyiceberg's syntax, for example ``"booking_date = '2026-11-30'"``. The operator refuses to run without
    a filter, so a missing or mistyped template can never truncate the whole table.

``dynamic_partition_overwrite``
    Replaces every partition that the new rows touch.

``upsert``
    Updates rows that match on ``upsert_keys`` (by default the table's identifier fields) and inserts the
    rest.

Schema handling
"""""""""""""""

``extra_columns`` adds constant columns to every row, such as ``{"_batch_id": "{{ run_id }}"}``.
With ``cast_to_table_schema=True`` (the default) the operator then keeps only the table's columns, fills
missing optional columns with nulls and casts every column to the table's type. A missing required column
fails the task before anything is committed. CSV and JSON files are parsed with the table's column types,
so values such as ``2026-11-30`` stay strings when the column is a string.

Empty sources
"""""""""""""

A glob that matches no files, or files with no rows, counts as an empty source. A URI without glob
characters must exist. ``on_empty_source`` controls what happens:

``delete_filtered`` (default)
    Deletes the rows matching ``overwrite_filter``, so an empty day replaces the day's earlier data with
    nothing. Without a filter, for example in ``append`` mode, the table is left untouched.

``skip``
    Leaves the table untouched.

``fail``
    Fails the task.

Reruns, concurrency and limits
""""""""""""""""""""""""""""""

Every commit stores ``airflow.dag_id``, ``airflow.run_id``, ``airflow.task_id`` and
``airflow.try_number`` in the snapshot summary, so each snapshot can be traced to the task try that
wrote it.

A commit that conflicts with a concurrent writer is retried up to ``commit_retries`` times with
exponential backoff. The operator takes no lock, so runs that write the same slice at the same time
should be prevented in the Dag, for example with ``max_active_runs=1``.

The whole source is loaded into memory as a single Arrow table before it is written. Size each run's
input to fit comfortably in a worker's memory, for example by writing one partition per task.

Catalogs and credentials
""""""""""""""""""""""""

The operator works with any catalog type the :ref:`Iceberg connection <howto/connection:iceberg>`
supports. For the AWS Glue catalog, set ``"type": "glue"`` in the connection extra and pass
``aws_conn_id`` to reuse the credentials and region of an AWS connection.

The hook method :meth:`~airflow.providers.apache.iceberg.hooks.iceberg.IcebergHook.write_table` holds
the write logic, so ``@task`` code that already has an Arrow table can call it directly.

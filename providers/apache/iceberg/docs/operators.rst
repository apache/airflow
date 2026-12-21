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

The operator, and the hook's write methods, need the provider's ``write`` extra, which installs
``pyarrow`` and ``pyiceberg`` 0.12 or later:

.. code-block:: bash

    pip install 'apache-airflow-providers-apache-iceberg[write]'

Without it the provider keeps its catalog-only requirement of ``pyiceberg`` 0.8 or later, so the
catalog methods and ``get_token`` work with older ``pyiceberg`` versions.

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
    a filter, so a missing or mistyped template can never truncate the whole table. Every source row must
    also match the filter: the overwrite deletes the matching rows and then appends all new rows, so a row
    outside the filter would be appended again on every rerun. The task fails before committing if any
    row falls outside it.

``dynamic_partition_overwrite``
    Replaces every partition that the new rows touch. This needs a partitioned table whose partition
    fields all use the identity transform: pyiceberg refuses a table without partitions, and a table
    partitioned by a transform such as ``day(ts)`` or ``bucket(16, id)``. Use ``overwrite`` with a filter
    on such tables.

``upsert``
    Updates rows that match on ``upsert_keys`` (by default the table's identifier fields) and inserts the
    rest. Matched rows are replaced as a whole, so every source file, together with ``extra_columns``,
    must have every column of the table, including every field of a struct. A file missing a column or a
    struct field fails the task instead of setting it to null on every matched row. In JSON a key missing
    from a single row cannot be told apart from a null, so it sets that value to null on the matched row.

Schema handling
"""""""""""""""

``extra_columns`` adds constant columns to every row, such as ``{"_batch_id": "{{ run_id }}"}``.
With ``cast_to_table_schema=True`` (the default) the operator then keeps only the table's columns, fills
missing optional columns and struct fields with nulls and casts every column to the table's type, including
the values inside ``struct`` and ``list`` columns. Source columns that are not in the table are
dropped and logged as a warning, which catches a misspelled column name. A missing required column, or a
null in one, fails the task before anything is committed. Files of a glob whose types differ, such as
``int32`` in one Parquet file and ``int64`` in another, are widened to a common type first.

CSV and JSON files are parsed with the table's column types, so values such as ``2026-11-30`` stay strings
when the column is a string. Types that pyarrow's readers cannot parse directly are read as strings and
converted: ``date``, ``time``, ``uuid`` and ``fixed`` values, and in CSV ``timestamptz`` values. In JSON this
also applies inside ``struct`` and ``list`` columns. A ``timestamptz`` value without an offset is taken as UTC in both
formats.

In CSV only an empty unquoted field is null, as a missing key or ``null`` is in JSON. A quoted ``""`` stays an
empty string, and values such as ``NA``, ``null`` or ``N/A`` are kept as written, so in a numeric column they
fail the task. Quoted values may contain line breaks.

Some column types cannot be loaded from every format. The table may still have such columns, and files
that leave them out load normally:

* CSV cannot load ``struct``, ``list`` or ``map`` columns.
* JSON cannot load ``map`` columns.

Nanosecond timestamps are written as microseconds only when pyiceberg's
``PYICEBERG_DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE`` setting is on, which truncates them as pyiceberg does.
Otherwise a value with sub-microsecond digits fails the task rather than losing precision.

With ``cast_to_table_schema=False`` the source's own types must already match the table. CSV and JSON
carry no types, so in practice this is only useful with Parquet.

Empty sources
"""""""""""""

Files with no rows count as an empty source. A URI without glob characters must exist, and a glob that
matches no files fails the task, so a late upstream or a typo in the path is never mistaken for an empty
day. So does an empty ``source`` list, for example ``source=list_files.output`` when the listing found
nothing. Set ``allow_unmatched_globs=True`` when no matching files is a normal outcome; each glob without
matches, or the empty list, is then logged as a warning and contributes no rows. ``on_empty_source`` controls what happens
when the source has no rows:

``delete_filtered`` (default)
    In ``overwrite`` mode, deletes the rows matching ``overwrite_filter``, so an empty day replaces the
    day's earlier data with nothing. A filter that renders to an empty string fails the task, as it does
    when the source has rows. In other modes the table is left untouched.

``skip``
    Leaves the table untouched.

``fail``
    Fails the task.

Reruns, concurrency and limits
""""""""""""""""""""""""""""""

Every commit stores ``airflow.dag_id``, ``airflow.run_id``, ``airflow.task_id``, ``airflow.map_index``
and ``airflow.try_number`` in the snapshot summary, so each snapshot can be traced to the task try that
wrote it, along with an ``airflow.write_id`` unique to each write. The ``snapshot_id`` in XCom is the
snapshot this write created, found by its ``airflow.write_id`` so that a concurrent writer, such as another
mapped instance of the task, is never mistaken for it. It is ``None`` when the write committed nothing,
for example a delete that matched no rows or an upsert that changed nothing.

A commit that conflicts with a concurrent writer is retried by pyiceberg, as configured by the table's
``commit.retry.*`` properties (``commit.retry.num-retries`` defaults to 4). The operator takes no lock, so runs that write the same slice at the same time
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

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

.. _howto/iceberg:append:

Appending rows
==============

:meth:`~airflow.providers.apache.iceberg.hooks.iceberg.IcebergHook.append` writes rows to an
Iceberg table through pyiceberg, using the catalog of the :ref:`Iceberg connection <howto/connection:iceberg>`:

.. code-block:: python

    from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook

    IcebergHook().append(
        "analytics.events",
        [{"id": 1, "name": "alpha"}],
    )

It is meant for small, in-memory batches, such as the result of a previous task. The rows are held
in memory and written as new data files in one commit. For large volumes use an engine such as
Spark or Trino.

Pass a ``list[dict]`` or a ``pyarrow.Table``. Anything else, such as a generator, a tuple or a
``RecordBatchReader``, raises ``TypeError``. If the input is empty, ``append`` logs a message and
returns without writing data files or committing a snapshot.

Schema alignment
----------------

Both input types are matched to the table schema by column name:

* The order of the keys or columns does not matter.
* An optional column that is left out is written as null.
* A required column that is missing, or that contains nulls, raises ``ValueError`` before anything is
  written.
* A key or column that is not in the table schema raises ``ValueError``, so a typo in a name is not
  turned into a column of nulls. Pass ``drop_unknown_columns=True`` to drop such keys instead; the
  dropped names are logged as a warning.
* The same check applies to names inside nested columns: a field that is not part of a ``struct``,
  including a struct inside a ``list`` or a ``map``, raises ``ValueError`` naming it (for example
  ``addr.ctiy``), unless ``drop_unknown_columns=True``.
* Struct fields are also matched by name, so reordered fields and omitted optional fields are fine.
* A float or ``Decimal`` with a fractional part for an integer column raises ``ValueError`` for a
  ``list[dict]``, and pyarrow raises for a ``pa.Table``, instead of truncating the value.

Commit conflicts
----------------

The hook does not retry. When two writers commit to the same table at the same time, pyiceberg 0.12
and later retries the commit on its own, controlled by the table properties ``commit.retry.num-retries``,
``commit.retry.min-wait-ms``, ``commit.retry.max-wait-ms`` and ``commit.retry.total-timeout-ms``.
If the conflict is still not resolved, ``pyiceberg.exceptions.CommitFailedException`` is raised and the
task's own ``retries`` and ``retry_delay`` apply. Older pyiceberg versions raise on the first conflict.

The data files written by a commit that failed are not removed. Clean them up with Iceberg's
orphan-file removal.

File access
-----------

The data files are written with the file IO that pyiceberg builds from the catalog configuration, that is the
connection extras (for example ``warehouse`` or ``s3.region``) and the environment, in the same way as
for reads through ``load_table``. The Airflow AWS, GCS and Azure connections are not used.

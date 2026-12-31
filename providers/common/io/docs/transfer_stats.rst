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

Transfer statistics
===================

A transfer can report what it moved with :class:`~airflow.providers.common.io.transfer_stats.TransferStats`:
rows, bytes and files read and written, timing, status, and the cursor of an incremental load. One
instance describes one stream, so a transfer that moves several tables reports one per table.

A count is ``None`` when the transfer does not know it. ``0`` means nothing was moved. Credentials
are stripped from ``source_uri`` and ``destination_uri`` when the instance is created.

``rows_written`` counts the rows the transfer sent and the destination accepted, not the rows that
changed there:

* Where the engine reports the rows it loaded, such as the result of a ``COPY`` or of a load job,
  ``rows_written`` is that number.
* A load with ``replace=True`` counts a row that replaced an existing one once, like a new row, even
  where the engine reports it as two changed rows.

``requeried_fields`` names the counts that were not taken from the transfer itself but from a
query afterwards, such as a ``COUNT(*)`` on the destination table.

Counts from a hook
------------------

A hook returns only the counts it knows, or ``None`` when it knows none, as a
:class:`~airflow.providers.common.io.transfer_stats.TransferCounts` dict such as
``{"rows_written": 1200}``. A count it leaves out is unknown, never ``0``. The operator adds what
the hook does not know, the URIs, timing and status, with
:func:`~airflow.providers.common.io.transfer_stats.build_transfer_stats`. A count with an unknown
name or a value that is not a non-negative integer is logged and dropped, and so are counts that
are not a dict, because the data has already moved and a wrong count should not fail the
transfer. A failed transfer has no counts, so it is published with its status and timing only.

Publishing
----------

:func:`~airflow.providers.common.io.transfer_stats.publish_transfer_stats` publishes the streams
from inside ``execute`` to two places:

* **XCom**, under the ``transfer_stats`` key, as ``{"schema_version": 1, "streams": [...]}``.
  :func:`~airflow.providers.common.io.transfer_stats.load_streams` reads it back and rejects a
  schema version it does not know.
* **Metrics**, a ``transfer.<count>`` counter for each known count and a ``transfer.duration`` timer,
  tagged with ``dag_id``, ``task_id``, ``stream`` and ``status``. Tags reach the backend only where
  it supports them.

A failure to publish is logged and does not fail the task.

:func:`~airflow.providers.common.io.transfer_stats.build_lineage` returns the task's OpenLineage
datasets with the ``inputStatistics`` and ``outputStatistics`` facets attached. A side gets the facet
only when it has exactly one dataset, because one count cannot be split between several datasets. It
needs the ``openlineage`` extra of this provider.

Operators that publish them
---------------------------

:class:`~airflow.providers.common.io.operators.file_transfer.FileTransferOperator` reports the files
it copied and their bytes, as one stream without a name; keys it skips count as neither. A failed
copy, including one stopped by ``execution_timeout``, reports ``status="failed"`` and no counts,
because part of it may have been written. See
:ref:`howto/operator:FileTransferOperator`.

Example
-------

An operator that copies a CSV file and reports what it moved:

.. exampleinclude:: /../tests/system/common/io/example_transfer_stats.py
    :language: python
    :dedent: 0
    :start-after: [START howto_transfer_stats_operator]
    :end-before: [END howto_transfer_stats_operator]

A downstream task reads the statistics back:

.. exampleinclude:: /../tests/system/common/io/example_transfer_stats.py
    :language: python
    :dedent: 0
    :start-after: [START howto_transfer_stats_read]
    :end-before: [END howto_transfer_stats_read]

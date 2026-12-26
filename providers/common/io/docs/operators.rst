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

IO Operators
=============

These operators perform various operations on a filesystem or object storage.

.. _howto/operator:FileTransferOperator:

Transfer a file
~~~~~~~~~~~~~~~

Use the :class:`~airflow.providers.common.io.operators.file_transfer.FileTransferOperator` to copy a file from one
location to another. Parameters of the operator are:

- ``src`` - source path as a str or ObjectStoragePath
- ``dst`` - destination path as a str or ObjectStoragePath
- ``src_conn_id`` - source connection id (default: ``None``)
- ``dst_conn_id`` - destination connection id (default: ``None``)
- ``if_exists`` - ``"fail"``, ``"skip"`` or ``"overwrite"`` when the destination exists (default:
  ``"fail"`` for a single file, ``"skip"`` for a prefix)
- ``overwrite`` - backward-compatible alias: ``True`` is ``if_exists="overwrite"``, ``False`` is
  ``if_exists="fail"``

If the ``src`` and the ``dst`` are both on the same object storage, copy will be performed in the object storage.
Otherwise the data will be streamed from the source to the destination.

A file copied to an exact destination key never leaves a partial object behind when the copy
fails: the key is either absent or still holds the object that was there before, so a retry copies it
again. On local and other filesystems that write in place, the file is written to a hidden temporary
sibling and renamed into place; on object stores the server-side copy replaces the key in one step and
a streamed upload that fails is discarded. When ``dst`` names a directory (a string ending in ``/``, a
bucket root, or an existing directory), the file is copied into it as before.

The example below shows how to instantiate the FileTransferOperator task.

.. exampleinclude:: /../tests/system/common/io/example_file_transfer_local_to_s3.py
    :language: python
    :dedent: 4
    :start-after: [START howto_transfer_local_to_s3]
    :end-before: [END howto_transfer_local_to_s3]

Transfer a directory or prefix
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

When ``src`` is a directory or prefix (a string ending in ``/``, or a path for which ``is_dir()`` is
true), the operator copies every object under it through the common.io prefix-copy helpers
(see :ref:`howto/transfer:io:prefix-copy-helpers`). These parameters apply only to a prefix:

- ``match_glob`` - copy only keys whose path relative to ``src`` matches this glob (default: ``None``).
  As with GCS ``match_glob`` and fsspec, ``*`` stays within one path component and ``**`` crosses
  ``/``: ``"*.csv"`` matches top-level keys, ``"**/*.csv"`` matches at any depth
- ``keep_structure`` - keep the relative keys under ``dst``, or write every object directly under it
  (default: ``True``)
- ``chunk_size`` - bytes per chunk when an object is streamed between two stores (default: 8 MiB)

For a prefix, the default ``if_exists="skip"`` leaves keys that already exist at the destination, so a
re-run only copies what is missing; ``"fail"`` fails before anything is copied. If two source keys
would be written to the same destination key (``keep_structure=False``), the task fails before anything
is copied.

A source prefix that does not exist fails the task with ``FileNotFoundError``, so a typo in ``src`` is
not reported as an empty copy; a prefix that exists and holds nothing returns ``[]``. When ``dst`` lies
inside ``src`` on the same storage (``data/`` to ``data/backup/``), keys under ``dst`` are left out of
the copy, so a re-run does not copy the earlier copy again. ``src`` and ``dst`` cannot be the same prefix.

For a prefix the operator returns the list of destination URIs it copied (skipped keys are not in it),
which is pushed to XCom by default. A single file returns ``None``, as before.

.. code-block:: python

    copy_reports = FileTransferOperator(
        task_id="copy_reports",
        src="s3://reports/2026/",
        dst="gs://archive/reports/2026/",
        source_conn_id="aws_default",
        dest_conn_id="google_cloud_default",
        match_glob="**/*.csv",
    )

Per-task storage options
~~~~~~~~~~~~~~~~~~~~~~~~

``source_storage_options`` and ``destination_storage_options`` pass options to each side's
filesystem for this task only. They are handed to the provider's ``get_fs(conn_id, storage_options)``,
so which keys are understood, and how, is up to that provider's filesystem module. A side with options
gets a filesystem of its own for the task and never changes the store shared by other tasks on the
same connection, so two tasks with different options never share one. Both are templated and apply
to single files and prefixes. A provider whose ``get_fs`` takes no storage options fails the task
with a clear error, and so does an option its filesystem refuses: the error names the side, the
options and the scheme. For filesystems that build their client on first use, such as s3fs, the client
is built before the copy starts, so a refused option is reported this way too.
When a single file with options is copied to a directory (a string ending in ``/``, a bucket root, or
an existing directory), it is written inside it under its own name, as without options.

.. code-block:: python

    copy_with_options = FileTransferOperator(
        task_id="copy_with_options",
        src="s3://exports/2026/",
        dst="file:///data/exports/2026/",
        source_conn_id="aws_default",
        destination_storage_options={"auto_mkdir": True},
    )

Transfer statistics
~~~~~~~~~~~~~~~~~~~

Each copy publishes what it moved as :doc:`transfer statistics <transfer_stats>`: the number of files
copied and their bytes, the timing and the status. Keys skipped by ``if_exists`` count as neither. The
bytes of a prefix copy come from the source listing, so they are unknown for a store whose listing
gives no size, and a single file is sized with one extra metadata call once it is copied. A failed
copy reports ``status="failed"`` and no counts. When one object is copied, the OpenLineage datasets
on completion carry the same counts.

Subclassing FileTransferOperator
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``execute`` is final. A subclass, such as a provider operator kept as a thin wrapper over
``FileTransferOperator``, maps its own arguments onto ``src``, ``dst``, ``if_exists`` and the other
parameters in ``prepare_transfer``. It runs after the templated fields are rendered, before the copy,
and again for the OpenLineage start facets, so lineage names the paths that are actually copied. The
start event may run in a forked process or a thread, so the method can run more than once per task
instance: keep it deterministic and free of side effects. Do the mapping there rather than in
``__init__``: ``__init__`` runs when the Dag is parsed, when a templated field can still be
``"{{ ds }}/out.csv"`` or an ``XComArg``.

.. code-block:: python

    class ReportCopyOperator(FileTransferOperator):
        template_fields = (*FileTransferOperator.template_fields, "report_date")

        def __init__(self, *, report_date: str, **kwargs):
            super().__init__(src="", dst="", **kwargs)
            self.report_date = report_date

        def prepare_transfer(self) -> None:
            self.src = f"s3://reports/{self.report_date}/"
            self.dst = f"gs://archive/reports/{self.report_date}/"

An argument of a deprecated wrapper, or a missing optional dependency, that has no equivalent in
``FileTransferOperator`` or in the common.io helpers may keep the wrapper's previous code path for one
release. ``prepare_transfer`` then calls
``keep_previous_transfer(transfer, reason=..., removal_release=...)``: ``execute`` raises an ``AirflowProviderDeprecationWarning`` that names the reason and the release that
removes the path, and runs ``transfer(context)`` instead of the copy. The OpenLineage start facets of
such a run are empty. List every such case in the provider's migration guide.

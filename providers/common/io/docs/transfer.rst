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

.. _howto/transfer:io:

Transferring a File
===================

The IO Provider package operators allow you to transfer files between various
locations, like local filesystem, S3, etc.

Default Connection ID
~~~~~~~~~~~~~~~~~~~~~

IO Operators under this provider make use of the default connection ids associated
with the connection scheme or protocol. This is typically obtained from environment
variables.

.. _howto/transfer:io:prefix-copy-helpers:

Copying a prefix from Python code
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``airflow.providers.common.io.path_copy`` contains the helpers that copy every object under a
prefix from one ``ObjectStoragePath`` to another. They are plain functions, so a ``@task`` can call
them directly. The path can come from ``airflow.sdk`` (Airflow 3) or ``airflow.io.path``
(Airflow 2.11).

* ``plan_prefix_copy`` lists the source once and returns what would be written, without writing.
  A source prefix that does not exist raises ``FileNotFoundError``; one that exists and is empty
  gives an empty plan. When the destination lies inside the source on the same storage, keys under
  the destination are left out, so a re-run does not copy the earlier copy again.
* ``copy_prefix`` copies the plan. ``if_exists`` decides what happens to keys already present at
  the destination: ``"skip"`` (default) leaves them and copies the rest, so a re-run only copies what
  is missing; ``"overwrite"`` replaces them; ``"fail"`` raises before anything is copied.
  ``keep_structure=False`` writes every object directly under the destination and fails before
  copying anything if two keys would end up with the same name. A source key with a ``.`` or ``..``
  segment (``a/../b.csv``), which object stores accept, also fails the copy before anything is
  written, because it would resolve outside the source and destination prefixes.
* ``match_glob`` follows fsspec and GCS ``match_glob``: ``*`` stays within one path component and
  ``**`` crosses ``/``. ``"*.csv"`` only matches top-level keys; ``"**/*.csv"`` matches them at
  any depth.
* ``copy_object`` copies one object. Within one store it uses the filesystem's own copy; across
  stores it streams the object in chunks of ``chunk_size`` bytes.

A failed copy never leaves a partial object at the destination key: the key is either absent or
still holds the object that was there before, so a retry with ``if_exists="skip"`` copies it again.

* On object stores (S3, GCS, Azure Blob/ADLS, OneDrive/SharePoint) a server-side copy replaces the
  key in one step, and a streamed upload is only published when it completes. A failed upload is
  discarded (for example, an S3 multipart upload is aborted).
* On every other filesystem (local disk, memory, SFTP, HDFS, ...), which writes a file in place, the
  object is written to a hidden temporary sibling (``.<name>.<random>.tmp``) and renamed onto the
  destination once complete. The temporary object is removed when the copy fails. A task that is
  killed before it can clean up may leave one behind; it never replaces the destination.
  If the destination key is an existing directory, ``IsADirectoryError`` is raised before anything
  is written.

The temporary-and-rename step is not used on object stores, where a rename is a second full copy
plus a delete.

.. code-block:: python

    from airflow.providers.common.io.path_copy import copy_prefix
    from airflow.sdk import ObjectStoragePath, task


    @task
    def copy_reports() -> list[str]:
        src = ObjectStoragePath("s3://reports/2026/", conn_id="aws_default")
        dst = ObjectStoragePath("gs://archive/reports/2026/", conn_id="google_cloud_default")
        return [str(item.destination) for item in copy_prefix(src, dst, match_glob="**/*.csv")]

Directory rows and keys that end in ``/`` are not copied by default. Pass ``entries_filter`` to apply
a different folder-marker policy to the rows of the source listing.

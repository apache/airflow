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

Bucket Operators
=================

HuggingFaceBucketOperator
-------------------------

``HuggingFaceBucketOperator`` synchronizes a local directory with an existing
Hugging Face Bucket. Set exactly one of ``source`` and ``destination`` to an
``hf://buckets/<namespace>/<bucket>[/<prefix>]`` URI to upload or download.
The other argument must be a local directory on the task worker. The operator
accepts ``include`` and ``exclude`` fnmatch patterns matched against paths
relative to the sync root, ``delete`` (default
``False``), ``dry_run`` (default ``False``), and ``huggingface_conn_id``. When
``delete=True``, destination files missing from the source are removed; this is
opt-in. Delete candidates are limited to paths that pass ``include`` and
``exclude``. A destination file filtered out by these patterns is left untouched,
so use patterns such as ``logs/*`` to protect files under a directory during a
delete sync. For example, ``keep.txt`` matches only that path at the sync root,
not ``sub/keep.txt``. It returns the Bucket
URI, not file data or sync metadata, through XCom. The Bucket must already exist;
creation, deletion, and settings changes are outside this operator's scope.

The configured token needs permission to read the Bucket for downloads and
write to it for uploads. Bucket synchronization requires
``huggingface-hub>=1.16.0``; other provider features support the package minimum
version.

Large transfers can take substantial time, so set a task timeout appropriate
for the expected data size. Local paths refer to the worker filesystem and
must be accessible to the task process.

.. code-block:: python

   from airflow.providers.huggingface.operators.buckets import HuggingFaceBucketOperator

   upload = HuggingFaceBucketOperator(
       task_id="upload_checkpoint",
       source="/worker/checkpoints",
       destination="hf://buckets/my-org/training/checkpoints",
       huggingface_conn_id="huggingface_default",
   )
   download = HuggingFaceBucketOperator(
       task_id="download_checkpoint",
       source="hf://buckets/my-org/training/checkpoints",
       destination="/worker/evaluation/checkpoints",
       huggingface_conn_id="huggingface_default",
   )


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

Bundles
#######

Dag bundles allow Airflow to load Dags from external sources. For a general overview see
:doc:`apache-airflow:administration-and-deployment/dag-bundles`.

GCSDagBundle
============

Use the :class:`~airflow.providers.google.cloud.bundles.gcs.GCSDagBundle` to configure a GCS bundle in your Airflow's
``[dag_processor] dag_bundle_config_list``.

Example of using the GCSDagBundle:

**JSON format example**:

.. code-block:: bash

    export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
      {
        "name": "my-gcs-dags",
        "classpath": "airflow.providers.google.cloud.bundles.gcs.GCSDagBundle",
        "kwargs": {
          "gcp_conn_id": "google_cloud_default",
          "bucket_name": "my-airflow-bucket",
          "prefix": "dags/",
          "refresh_interval": 60
        }
      }
    ]'

GCSArchiveDagBundle
===================

Use :class:`~airflow.providers.google.cloud.bundles.gcs.GCSArchiveDagBundle` when the Dags are published as
one ``.tar.gz`` object. :class:`~airflow.providers.google.cloud.bundles.gcs.GCSDagBundle` downloads every
object under ``prefix`` one at a time. Each object costs a full request round-trip, so bundles made of
many small files can take a long time to stage — a cost paid by every component that stages the bundle,
which with ephemeral workers (e.g. KubernetesExecutor task pods) means on every task start.

``GCSArchiveDagBundle`` stages the bundle from the ``archive_object``: one metadata read to detect changes
(the archive is not downloaded again while the ETag marker in the staged tree matches the object's ETag),
one download pinned to that object generation, then a local unpack and a swap into place. The archive is the
only source of the Dags. Configure this class instead of ``GCSDagBundle``; there is no ``prefix`` argument
and no second copy to keep in sync.

Archive mode requires Python 3.11.4 or later, because unpacking uses ``tarfile`` ``filter="data"``
(added in that release). Constructing ``GCSArchiveDagBundle`` on an older interpreter raises
``RuntimeError``.

.. code-block:: bash

    export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
      {
        "name": "my-gcs-dags",
        "classpath": "airflow.providers.google.cloud.bundles.gcs.GCSArchiveDagBundle",
        "kwargs": {
          "gcp_conn_id": "google_cloud_default",
          "bucket_name": "my-airflow-bucket",
          "archive_object": "bundle-archives/dags.tar.gz",
          "refresh_interval": 60
        }
      }
    ]'

Publishing the archive is the responsibility of your deployment process. Members are extracted relative to
the bundle root, so pack the contents of the Dags directory rather than the directory itself — for example:

.. code-block:: bash

    tar -C ./dags -czf dags.tar.gz .
    gcloud storage cp dags.tar.gz gs://my-airflow-bucket/bundle-archives/dags.tar.gz

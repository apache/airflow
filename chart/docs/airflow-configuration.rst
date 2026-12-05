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

Configuring Airflow
===================

The Helm Chart allows for setting arbitrary Airflow configuration in values file under the ``config`` key.
Some of the defaults in the chart may differ from those of core Airflow and can be found in
`values.yaml <https://github.com/apache/airflow/blob/main/chart/values.yaml>`__.

As an example of setting arbitrary configuration, the following ``override.yaml`` file demonstrates how one would
allow Airflow UI users to view the Airflow configuration directly via UI:

.. code-block:: yaml
   :caption: override.yaml

   config:
     api:
       expose_config: 'True'  # by default this is 'False'

Generally speaking, it is useful to familiarize oneself with the Airflow
configuration prior to installing and deploying the service.

.. note::

   The recommended way to load example Dags using the official Docker image and chart is to configure the ``AIRFLOW__CORE__LOAD_EXAMPLES`` environment variable
   in ``extraEnv`` (see :doc:`Parameters reference <parameters-ref>`). The official Docker image has ``AIRFLOW__CORE__LOAD_EXAMPLES=False``
   set within the image, so you need to override it with an environment variable, when deploying the chart, in order for the examples to be present.

Dag processor sessions
----------------------

With Airflow 3.5 and later, set ``airflowVersion`` to match the installed Airflow image. A release
with the API server and Dag processor enabled synchronizes ``dagProcessor.dagBundleConfigList``
in its migration Job. This configuration must include every bundle in the shared metadata database.
Synchronization deactivates bundles omitted from the configuration.

For multiple releases sharing a database, run ``airflow dag-processor-sync-bundles`` on a trusted
host with the complete bundle configuration to reconcile the deployment, including planned removals.
When provisioning only one release's subset, run ``airflow dag-processor-sync-bundles
--keep-unconfigured-bundles`` to preserve the other releases' bundles. The default migration Job
uses this flag when the Dag processor is enabled and the API server is disabled. If you manage
migrations separately or override ``migrateDatabaseJob.args``, use the corresponding command after
the database migration. The migration image does not need custom bundle classes: a bundle whose
class it cannot import is provisioned without its view URL. Run the command from an image that
contains the class to record the URL.

Each Dag processor pod starts a token provisioner that writes a short-lived credential to an
in-memory volume and rotates it for the life of the pod. The processor mounts the volume read-only
and connects to the Execution API using the chart's service URL. New replicas and temporary replicas
created during a rolling update each receive their own session. Replicas that process the same bundle
must see the same Dag files. The built-in provisioner authorizes the configured bundle names.
For a processor-only release, configure just the bundles that release should serve and point
``config.core.execution_api_server_url`` at the trusted release's Execution API. When the
built-in provisioner uses the chart's JWT secret environment variable, set ``jwtSecretName`` to
the corresponding Secret in the processor namespace. For a private-key signer, disable
``enableBuiltInSecretEnvVars.AIRFLOW__API_AUTH__JWT_SECRET`` and mount the key as described below.

.. code-block:: yaml
   :caption: values.yaml

   dagProcessor:
     replicas: 2
     tokenProvisioner:
       validForSeconds: 600

When you upgrade from an Airflow version before 3.5, the old Dag processor pods still connect to the
metadata database. Stop them before the new pods start by replacing the rolling update for that upgrade,
then remove the override:

.. code-block:: yaml
   :caption: values.yaml

   dagProcessor:
     strategy:
       type: Recreate
       rollingUpdate: null

Use ``dagProcessor.env`` and ``dagProcessor.extraVolumeMounts`` for credentials required to read
the bundle or publish processor logs to an external backend. Of the global environment settings,
only ``AIRFLOW__CORE__LOAD_EXAMPLES`` is forwarded
to the processor and provisioner. The catalog migration Job also receives this setting when
``migrateDatabaseJob.applyCustomEnv`` is false so all three agree on the example bundles.
To enable examples, set it explicitly in ``extraEnv``. Global volume mounts apply to the other components.
After an install or upgrade, Helm prints the global ``AIRFLOW__*`` settings that the processor does not
receive. Configure bundles with ``dagProcessor.dagBundleConfigList`` rather than a global
``AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST``, and set JWT issuer, audience, algorithm, key ID
and private key path overrides in ``dagProcessor.tokenProvisioner.env`` as well. Rendering fails when either is set only
globally, because the processor or provisioner would otherwise use different values.
Keep signing keys and database credentials out of the shared ``config`` ConfigMap. The provisioner
gets the chart's JWT signing Secret through its own environment. Dag code in the processor container
cannot read that environment, but anyone who can run commands in the pod can; use an external issuer
to keep the signing key out of processor pods. For a private-key file, configure
``dagProcessor.extraVolumes`` and mount that volume only through ``dagProcessor.tokenProvisioner.volumeMounts``.
Set signing environment variables in ``dagProcessor.tokenProvisioner.env``. The signer uses the
same image as the migration Job and respects ``images.useDefaultImageForMigration``. If the
processor image contains custom code, use a trusted image for these components. You can select
a separate signer image through ``dagProcessor.tokenProvisioner.image``.

To use an external issuer, set ``dagProcessor.tokenProvisioner.enabled: false``, mount the issued
credential read-only through ``dagProcessor.extraVolumeMounts`` and set
``config.dag_processor.execution_api_token_file`` to its path. The issuer must provide one
session per pod, including pods that overlap during rollouts, and retain that session identity when
rotating its token.

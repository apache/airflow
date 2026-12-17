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

Registry credentials
====================

By default the ORAS Hook and the ORAS Dag bundle authenticate with an
:doc:`ORAS Connection <connections/oras>`, or pull anonymously when no Connection is configured.
A registry credential provider instead supplies credentials when each registry command runs, so no
static registry password or Kubernetes Secret has to be stored.

Pass a :class:`~airflow.providers.cncf.oras.credentials.RegistryCredentialProvider` as
``credential_provider``. In a Dag bundle configuration, use a mapping with the provider's
``classpath`` and optional ``kwargs``. ``credential_provider`` cannot be combined with
``oras_conn_id``.

Cloud registry providers
------------------------

Cloud-specific implementations belong in their respective cloud provider packages so they can reuse
that provider's authentication stack and Airflow Connections without adding cloud SDK dependencies
to ``apache-airflow-providers-cncf-oras``.

Custom providers
----------------

Subclass :class:`~airflow.providers.cncf.oras.credentials.RegistryCredentialProvider` to support
a cloud registry or custom identity system. Implement ``get_credentials`` taking a
:class:`~airflow.providers.cncf.oras.credentials.RegistryCredentialRequest` (providing ``registry``
and ``repository``) and return
:class:`~airflow.providers.cncf.oras.credentials.RegistryCredentials` with either ``username`` and
``password`` for basic authentication, or ``identity_token`` for identity-token authentication.
The hook calls ``get_credentials`` before every registry command, so implementations can return
short-lived tokens or cache them until near expiry.

.. code-block:: python

    from airflow.providers.cncf.oras.credentials import (
        RegistryCredentialProvider,
        RegistryCredentialRequest,
        RegistryCredentials,
    )


    class ExampleCredentialProvider(RegistryCredentialProvider):
        def get_credentials(self, request: RegistryCredentialRequest) -> RegistryCredentials:
            return RegistryCredentials(identity_token=fetch_identity_token(request.registry))

Configure a custom provider in ``[dag_processor] dag_bundle_config_list`` with its ``classpath``
and optional ``kwargs``:

.. code-block:: bash

    export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
      {
        "name": "published-dags",
        "classpath": "airflow.providers.cncf.oras.bundles.oras.OrasDagBundle",
        "kwargs": {
          "repository": "registry.example.com/airflow/dags",
          "tracking_ref": "production",
          "credential_provider": {
            "classpath": "my_org.registry_auth.ExampleCredentialProvider",
            "kwargs": {"audience": "registry.example.com"}
          }
        }
      }
    ]'

The provider class is selected by the Hook arguments or the Dag bundle configuration, which the
Airflow deployment controls, and not by a Connection. Only reference classes you trust: they run in
the Dag processor and worker processes.

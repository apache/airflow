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

.. _howto/connection:alibaba_cloud:

Alibaba Cloud Connection
========================

Authenticating to Alibaba Cloud
-------------------------------

MaxCompute and OSS support access keys and RAM roles. Select the authentication
method in the connection's **Extra** field. The default connection IDs are
``maxcompute_default`` and ``oss_default``. AnalyticDB uses ``adb_spark_default``.

RAM roles for service accounts (RRSA)
-------------------------------------

On Alibaba Cloud Container Service for Kubernetes (ACK), enable RRSA and bind
the pod's service account to a RAM role. Configure the role's trust policy to
allow the service account to call ``AssumeRoleWithOIDC``. Grant the role only
the permissions required by the tasks running in that pod.

Check that each pod using the hook has the following environment variables
before Airflow starts:

* ``ALIBABA_CLOUD_ROLE_ARN`` identifies the service account's RAM role.
* ``ALIBABA_CLOUD_OIDC_PROVIDER_ARN`` identifies the cluster's OIDC provider.
* ``ALIBABA_CLOUD_OIDC_TOKEN_FILE`` points to the projected service account token.

Use ``RRSA`` to access resources directly as that role. An optional ``role_arn``
in the connection overrides the role for the OIDC exchange. The role must
trust the same service account. The token file and OIDC provider are configured
on the worker only. Do not copy tokens into the connection.

For example, use this **Extra** for a MaxCompute connection:

.. code-block:: json

    {
      "auth_type": "RRSA",
      "project": "example_project",
      "endpoint": "https://service.cn-hangzhou.maxcompute.aliyun.com/api"
    }

For OSS, set **Schema** to the default bucket if needed and use:

.. code-block:: json

    {
      "auth_type": "RRSA",
      "region": "cn-hangzhou"
    }

Assume a second RAM role
------------------------

To access resources through a second role, use ``RAM_ROLE_ARN`` and set
``role_arn`` to the target role. The hook obtains the source role from the
worker's RRSA environment, then calls ``AssumeRole``. Grant the source role
``sts:AssumeRole`` on the target and configure the target to trust the source.
For example, to access OSS in another account:

.. code-block:: json

    {
      "auth_type": "RAM_ROLE_ARN",
      "role_arn": "acs:ram::1234567890123456:role/oss-reader",
      "region": "cn-hangzhou"
    }

Both modes use the Alibaba Cloud credentials SDK to refresh temporary credentials.
If the exchange fails, the hooks do not fall back to access keys. To migrate,
keep the connection ID and service settings, remove ``access_key_id`` and
``access_key_secret``, and set the authentication method. Existing tasks can
continue to use the same connection ID.

Access keys
-----------

OSS requires an explicit ``auth_type``. MaxCompute defaults to ``AK`` when the
field is omitted. For example, the following **Extra** configures OSS:

.. code-block:: json

    {
      "auth_type": "AK",
      "region": "cn-hangzhou",
      "access_key_id": "<access key ID>",
      "access_key_secret": "<access key secret>"
    }

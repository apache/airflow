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



.. _howto/connection:snowflake:

Snowflake Connection
====================

The Snowflake connection type enables integrations with Snowflake.

Authenticating to Snowflake
---------------------------

Authenticate to Snowflake using the `Snowflake python connector default authentication
<https://docs.snowflake.com/en/user-guide/python-connector-example.html#connecting-using-the-default-authenticator>`_.

Default Connection IDs
----------------------

Hooks, operators, and sensors related to Snowflake use ``snowflake_default`` by default.

Configuring the Connection
--------------------------

Login
    Specify the snowflake username. For OAuth, the OAuth Client ID.

Password
    Specify the snowflake password. For public key authentication, the passphrase for the private key.
    For OAuth, the OAuth Client Secret. For Programmatic Access Token (PAT) authentication, specify
    the PAT token value and set the **Authenticator** field to ``programmatic_access_token``.

Schema (optional)
    Specify the snowflake schema to be used.

Extra (optional)
    Specify the extra parameters (as json dictionary) that can be used in the snowflake connection.
    The following parameters are all optional:

    * ``account``: Snowflake account name.
    * ``database``: Snowflake database name.
    * ``region``: Warehouse region.
    * ``warehouse``: Snowflake warehouse name.
    * ``role``: Snowflake role.
    * ``authenticator``: Set this in the **Authenticator** field of the connection form. In the Airflow 2 UI,
      leaving that field blank removes an ``authenticator`` key typed into the Extra JSON when the connection
      is saved. To connect using OAuth set this parameter ``oauth``. To connect without a stored secret using
      `Workload Identity Federation <https://docs.snowflake.com/en/user-guide/workload-identity-federation>`_,
      set it to ``workload_identity`` and also set ``workload_identity_provider`` (see below). For Programmatic Access
      Token (PAT) authentication, set it to ``programmatic_access_token`` and put the PAT token in the
      Password field. The same connection works for ``SnowflakeHook``, ``SnowflakeSqlApiHook``,
      ``SnowflakeCortexAgentHook`` and the ``pydanticai_snowflake`` connection type. See `Snowflake PAT documentation <https://docs.snowflake.com/en/user-guide/programmatic-access-tokens>`_.
    * ``workload_identity_provider``: The cloud whose workload identity is used as the Snowflake credential
      when ``authenticator`` is ``workload_identity``. One of ``AWS``, ``AZURE``, ``GCP`` or ``OIDC``. With
      Workload Identity Federation no long-lived secret (password, key-pair or PAT) is stored; the workload's
      cloud identity is the credential. Requires ``snowflake-connector-python>=3.17.0`` and the workload to
      run on the matching cloud. ``AWS``, ``AZURE`` and ``GCP`` fetch the identity token from the cloud's
      metadata service. ``OIDC`` instead requires the token to be supplied via ``token`` or ``token_file_path``
      (see below); see `custom OIDC configuration
      <https://docs.snowflake.com/en/user-guide/workload-identity-federation#label-wif-oidc-custom-configure-custom>`_.
    * ``token``: The OIDC ID token (JWT) used when ``workload_identity_provider`` is ``OIDC``. Prefer
      ``token_file_path`` for tokens that rotate.
    * ``token_file_path``: Path to a file holding the OIDC ID token used when ``workload_identity_provider``
      is ``OIDC``. The connector reads the token from this file, which suits projected or rotated tokens
      (for example a Kubernetes service-account token).
    * ``token_endpoint``: Specify token endpoint for external OAuth provider.
    * ``grant_type``: Specify grant type for OAuth authentication. Currently supported: ``refresh_token`` (default), ``client_credentials``, ``password`` (for external IdP token_endpoint only).
    * ``scope``: Specify OAuth scope to include in the access token request for any OAuth grant type.
    * ``oauth_username``: Specify IdP resource owner user name which is used for OAuth to include in the access token request for password OAuth grant type.
    * ``oauth_password``: Specify IdP resource owner user password which is used for OAuth to include in the access token request for password OAuth grant type.
    * ``refresh_token``: Specify refresh_token for OAuth connection.
    * ``azure_conn_id``: Azure Connection ID to be used for retrieving the OAuth token using Azure Entra authentication. Login and Password fields aren't required when using this method. Scope for the Azure OAuth token can be set in the config option ``azure_oauth_scope`` under the section ``[snowflake]``. Requires `apache-airflow-providers-microsoft-azure>=12.8.0`.
    * ``private_key_file``: Specify the path to the private key file.
    * ``private_key_content``: Specify the content of the private key file, either in plain text or base64 encoded. When using the Airflow UI to manage the Snowflake connection, you should base64 encode the ``private_key_content``. You can use the following Python code to encode the private key:

      .. code-block:: python

         import base64

         with open("path/to/private_key.pem", "rb") as key_file:
             private_key_content = base64.b64encode(key_file.read()).decode("utf-8")
             print(private_key_content)
    * ``session_parameters``: Specify `session level parameters <https://docs.snowflake.com/en/user-guide/python-connector-example.html#setting-session-parameters>`_.
    * ``insecure_mode``: Turn off OCSP certificate checks. For details, see: `How To: Turn Off OCSP Checking in Snowflake Client Drivers - Snowflake Community <https://community.snowflake.com/s/article/How-to-turn-off-OCSP-checking-in-Snowflake-client-drivers>`_.
    * ``host``: Target Snowflake hostname to connect to (e.g., for local testing with LocalStack).
    * ``port``: Target Snowflake port to connect to (e.g., for local testing with LocalStack).
    * ``ocsp_fail_open``: Specify `ocsp_fail_open <https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-connect#label-python-ocsp-choosing-fail-open-or-fail-close-mode>`_.
    * ``login_timeout``: Maximum number of seconds to wait for the login to Snowflake to complete.
      Must be a whole number of 0 or more. If not set, the connector's default is used. See the
      `connector parameters <https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api>`_.
    * ``network_timeout``: Maximum number of seconds to wait for a request to Snowflake to complete.
      Must be a whole number of 0 or more. If not set, the connector's default is used.
    * ``socket_timeout``: Maximum number of seconds to wait for a single socket connect or read.
      Must be a whole number of 0 or more. If not set, the connector's default is used.

      .. note::
         With ``snowflake-connector-python>=5.0.0``, ``network_timeout`` and ``socket_timeout`` are
         deprecated aliases and emit a ``DeprecationWarning``. ``network_timeout`` is copied to
         ``query_timeout`` and ``request_timeout``, and ``socket_timeout`` to ``connect_timeout`` and
         ``retry_timeout``. ``query_timeout`` limits how long a query may run, so
         ``network_timeout=60`` also cancels any query that runs longer than 60 seconds.
         ``retry_timeout`` caps the whole HTTP attempt, including the body download, so
         ``socket_timeout=30`` can stop a result download after 30 seconds even while data is
         still arriving. See the
         `connector upgrade guide <https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-upgrade>`_.
    * ``enable_server_session_keep_alive_auto_detection``: Whether closing the connection checks for
      async queries still running on it first. ``true`` (the default) keeps the server session open
      while any are running, so they finish; ``false`` always logs out on close, and Snowflake may
      cancel those queries. Takes effect with ``snowflake-connector-python>=5.0.0``; earlier connectors
      always keep the session while async queries run. The hook sets ``true`` when the extra is
      absent, so the connector's planned default change does not alter behaviour.
    * ``proxy_host``: Proxy hostname to use for connecting to Snowflake.
    * ``proxy_port``: Proxy port to use for connecting to Snowflake.
    * ``proxy_user``: Proxy username for authentication with the proxy server.
    * ``proxy_password``: Proxy password for authentication with the proxy server.

URI format example
^^^^^^^^^^^^^^^^^^

If serializing with Airflow URI:

.. code-block:: bash

   export AIRFLOW_CONN_SNOWFLAKE_DEFAULT='snowflake://user:password@/db-schema?account=account&database=snow-db&region=us-east&warehouse=snow-warehouse'

When specifying the connection as an environment variable in Airflow versions prior to 2.3.0, you need to specify the connection using the URI format.

Note that all components of the URI should be URL-encoded.

JSON format example
^^^^^^^^^^^^^^^^^^^

If serializing with JSON:

.. code-block:: bash

    export AIRFLOW_CONN_SNOWFLAKE_DEFAULT='{
        "conn_type": "snowflake",
        "login": "user",
        "password": "password",
        "schema": "db-schema",
        "extra": {
            "account": "account",
            "database": "database",
            "region": "us-east",
            "warehouse": "snow-warehouse"
        }
    }'

JSON format example with Programmatic Access Token (PAT)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To authenticate using a `Programmatic Access Token <https://docs.snowflake.com/en/user-guide/programmatic-access-tokens>`_,
set the PAT token as the password and set ``authenticator`` to ``programmatic_access_token``:

.. code-block:: bash

    export AIRFLOW_CONN_SNOWFLAKE_DEFAULT='{
        "conn_type": "snowflake",
        "login": "user",
        "password": "<programmatic_access_token>",
        "extra": {
            "authenticator": "programmatic_access_token",
            "account": "account",
            "database": "database",
            "warehouse": "snow-warehouse",
            "role": "role"
        }
    }'

JSON format example with Workload Identity Federation (WIF)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To authenticate without a stored secret using
`Workload Identity Federation <https://docs.snowflake.com/en/user-guide/workload-identity-federation>`_,
set ``authenticator`` to ``workload_identity`` and ``workload_identity_provider`` to the cloud the
workload runs on (here ``GCP``). No password, key-pair or token is stored; the workload's cloud identity
is the credential. The Snowflake side needs a ``TYPE = SERVICE`` user that trusts the workload's identity
and is granted a role with access to the target objects.

.. code-block:: bash

    export AIRFLOW_CONN_SNOWFLAKE_DEFAULT='{
        "conn_type": "snowflake",
        "login": "service-user",
        "extra": {
            "account": "account",
            "database": "database",
            "warehouse": "snow-warehouse",
            "role": "role",
            "authenticator": "workload_identity",
            "workload_identity_provider": "GCP"
        }
    }'

``SnowflakeSqlApiHook``, ``SnowflakeCortexAgentHook`` and the ``pydanticai_snowflake`` connection type call
Snowflake's REST APIs, which accept the workload's identity token directly instead of a connector session.
The token is requested from the cloud and reused until shortly before it expires. A connection that also
sets a private key uses key-pair authentication for these REST hooks. Each provider needs its cloud's client
library installed:

* ``AWS``: ``boto3`` with ``botocore>=1.41.0`` for ``sts:GetWebIdentityToken`` support.
  The workload's IAM role must be allowed to
  call it, and AWS outbound identity federation must be enabled for the account. This requirement applies
  only to the REST hooks; ``SnowflakeHook`` uses a signed ``GetCallerIdentity`` request by default and
  does not require outbound identity federation. ``GetWebIdentityToken`` is not available on
  the global STS endpoint. Region resolution uses ``AWS_REGION``, then ``AWS_DEFAULT_REGION``,
  then EC2 instance metadata. If none resolves, authentication fails with a configuration error.
  Regional STS endpoints are used even when legacy global endpoint settings are present.
* ``AZURE``: ``azure-identity`` (included in the provider's ``microsoft.azure`` extra).
  On AKS with workload identity the pod's federated identity is used,
  otherwise the managed identity. Set ``MANAGED_IDENTITY_CLIENT_ID`` for a user-assigned managed identity.
* ``GCP``: ``google-auth``. The ID token comes from the metadata identity endpoint and is issued
  to the workload's service account, even when ``GOOGLE_APPLICATION_CREDENTIALS`` is set.
* ``OIDC``: nothing extra; the token comes from the ``token`` or ``token_file_path`` extra.

Before fetching a WIF token or returning a cached one, REST hooks require a destination in
``snowflakecomputing.com``, ``snowflakecomputing.cn`` or ``snowflakecomputing.mil``. Suffixes match
DNS label boundaries. Administrators can add comma-separated trusted DNS suffixes through the process
environment variable ``SNOWFLAKE_WIF_ALLOWED_HOST_SUFFIXES`` for private deployments. Connection
extras cannot extend this allowlist. Supply a DNS hostname without a scheme, port, path or user info.

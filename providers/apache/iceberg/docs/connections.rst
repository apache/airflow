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

.. _howto/connection:iceberg:

Connecting to Iceberg
=====================

The Iceberg connection type connects to an Iceberg catalog using ``pyiceberg``.
The catalog is a REST catalog by default; any other catalog type pyiceberg supports,
such as AWS Glue, SQL or Hive, can be selected in the connection extra.
The hook provides catalog introspection (list namespaces, list tables, read schemas,
inspect partitions and snapshots), table writes, and OAuth2 token generation for
external engines like Spark, Trino, and Flink.

After installing the Iceberg provider in your Airflow environment, the corresponding
connection type of ``iceberg`` will be available.

Default Connection IDs
----------------------

Iceberg Hook uses the parameter ``iceberg_conn_id`` for Connection IDs and the value
of the parameter as ``iceberg_default`` by default. You can create multiple connections
in case you want to switch between environments.

Configuring the Connection
--------------------------

Catalog URI (Host)
    The URL of the Iceberg REST catalog endpoint.
    Example: ``https://your-catalog.example.com/ws/v1``

Client ID (Login)
    The OAuth2 Client ID for authenticating with the catalog.
    Leave empty for catalogs that don't require OAuth2 credentials (e.g., local catalogs).

Client Secret (Password)
    The OAuth2 Client Secret for authenticating with the catalog.

Extra (Optional)
    A JSON object with additional catalog properties passed to ``pyiceberg.catalog.load_catalog()``.
    Common properties:

    .. code-block:: json

        {
            "warehouse": "s3://my-warehouse/",
            "s3.endpoint": "https://s3.us-east-1.amazonaws.com",
            "s3.region": "us-east-1",
            "s3.access-key-id": "AKIA...",
            "s3.secret-access-key": "..."
        }

    For AWS/GCP/Azure deployments, prefer using IAM roles or environment-based
    credentials and pass only the ``warehouse`` path in extra.

    Set ``type`` to use a catalog other than REST. For example, for the AWS Glue catalog:

    .. code-block:: json

        {
            "type": "glue",
            "warehouse": "s3://my-warehouse/"
        }

    The Catalog URI, Client ID and Client Secret fields apply to REST catalogs; leave them empty
    for Glue. Other catalog types take their settings from extra as documented by pyiceberg.

    Catalog types other than REST need a package that the provider does not install by default.
    Without it, ``load_catalog`` raises ``NotInstalledError``:

    * ``glue``: ``boto3``, which the ``amazon`` extra installs (see below).
    * ``hive``: ``pyiceberg[hive]``.
    * ``sql``: ``pyiceberg[sql-sqlite]`` or ``pyiceberg[sql-postgres]``.
    * ``dynamodb``: ``pyiceberg[dynamodb]``.

Using credentials from an AWS connection
----------------------------------------

``IcebergHook`` and ``IcebergWriteOperator`` accept an optional ``aws_conn_id``. When it is set,
the hook fetches credentials (including temporary session credentials from an assumed role) and
the region from that AWS connection and passes them to the catalog and its S3 FileIO as
``client.access-key-id``, ``client.secret-access-key``, ``client.session-token`` and
``client.region``. Credential keys in extra are then ignored as a set and a warning is logged:
the ``client.*``, ``s3.*``, ``glue.*`` and ``dynamodb.*`` access keys, secret keys, session tokens
and profile names. pyiceberg prefers the ``s3.*`` and ``glue.*`` keys over ``client.*``, so leaving
them in place would silently mix credentials from two sources. Other keys in extra, such as
``s3.region`` or ``s3.endpoint``, still apply.

This needs the Amazon provider, installed with the ``amazon`` extra:

.. code-block:: bash

    pip install 'apache-airflow-providers-apache-iceberg[amazon]'

.. code-block:: python

    IcebergHook(iceberg_conn_id="iceberg_glue", aws_conn_id="aws_default")

Migration from 1.x
-------------------

In version 2.0.0, ``get_conn()`` now returns a ``pyiceberg.catalog.Catalog`` instance
instead of a token string. If you were using ``get_conn()`` to obtain OAuth2 tokens,
switch to ``get_token()``:

.. code-block:: python

    # Before (1.x)
    token = IcebergHook().get_conn()

    # After (2.0)
    token = IcebergHook().get_token()

The ``get_token_macro()`` method has been updated to use ``get_token()`` automatically,
so Jinja2 templates continue to work without changes.

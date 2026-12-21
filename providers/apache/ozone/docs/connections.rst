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


.. _howto/connection:ozone:

Apache Ozone Connections
========================

The ``ozone`` connection type is the main runtime contract for this provider.
It is used by hooks/operators/sensors/transfers for Native Ozone CLI execution
(``ozone sh`` / ``ozone fs``) and for security/runtime settings.

Provider runtime reads this connection via:
``airflow.providers.apache.ozone.utils.connection_schema``
(``OzoneConnSnapshot.from_connection(...)``).

The worker runtime must have:

* Java runtime
* Ozone CLI binary available in ``PATH``
* client config directory/files reachable from the worker runtime

Default connection IDs
----------------------

* ``ozone_default`` is used by ``OzoneCliHook`` and ``OzoneFsHook`` by default.
* ``ozone_admin_default`` is used by ``OzoneAdminHook`` by default.

Connection fields
-----------------

Host (required in Ozone CLI scope)
    The provider requires this field when it checks the connection. It does
    not pass the value to the Ozone client. The OM address comes from
    ``ozone-site.xml`` in ``ozone_conf_dir`` and from the URI in the task.

Port (required in Ozone CLI scope)
    The provider requires this field when it checks the connection. It does
    not pass the value to the Ozone client.

Extra
    JSON dictionary with canonical provider keys. Built-in provider code reads
    only fields defined in ``OzoneConnSnapshot``.

    Additional custom keys are allowed and available to DAG developers through
    ``hook.connection_snapshot.raw_extra``.

Connection extra keys (canonical)
---------------------------------

Ozone SSL/TLS scope:

* ``ozone_security_enabled``
* ``ozone_om_https_port``
* ``ozone_ssl_keystore_location``
* ``ozone_ssl_keystore_password``
* ``ozone_ssl_keystore_type``
* ``ozone_ssl_truststore_location``
* ``ozone_ssl_truststore_password``
* ``ozone_ssl_truststore_type``

Ozone Kerberos scope:

* ``hadoop_security_authentication`` (set ``kerberos`` to enable)
* ``kerberos_principal``
* ``kerberos_keytab``
* ``kerberos_password``
* ``krb5_conf`` (optional)
* ``ozone_conf_dir`` (recommended for all modes)

Connection extra by scenario
----------------------------

Use one of the following templates depending on your runtime mode.

1) Plain Ozone (no SSL, no Kerberos)
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: json

  {
    "ozone_conf_dir": "/opt/airflow/ozone-conf"
  }

2) Ozone with SSL/TLS
^^^^^^^^^^^^^^^^^^^^^

.. code-block:: json

  {
    "ozone_security_enabled": "true",
    "ozone_om_https_port": "9879",
    "ozone_ssl_keystore_location": "/opt/airflow/ssl/ozone-keystore.jks",
    "ozone_ssl_keystore_password": "<keystore-password>",
    "ozone_ssl_keystore_type": "JKS",
    "ozone_ssl_truststore_location": "/opt/airflow/ssl/ozone-truststore.jks",
    "ozone_ssl_truststore_password": "<truststore-password>",
    "ozone_ssl_truststore_type": "JKS",
    "ozone_conf_dir": "/opt/airflow/ozone-conf"
  }

3) Ozone with SSL/TLS and Kerberos using keytab
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: json

  {
    "ozone_security_enabled": "true",
    "ozone_om_https_port": "9879",
    "ozone_ssl_keystore_location": "/opt/airflow/ssl/ozone-keystore.jks",
    "ozone_ssl_keystore_password": "<keystore-password>",
    "ozone_ssl_keystore_type": "JKS",
    "ozone_ssl_truststore_location": "/opt/airflow/ssl/ozone-truststore.jks",
    "ozone_ssl_truststore_password": "<truststore-password>",
    "ozone_ssl_truststore_type": "JKS",
    "hadoop_security_authentication": "kerberos",
    "kerberos_principal": "testuser@EXAMPLE.COM",
    "kerberos_keytab": "/opt/airflow/keytabs/testuser.keytab",
    "krb5_conf": "/opt/airflow/kerberos-config/krb5.conf",
    "ozone_conf_dir": "/opt/airflow/ozone-conf"
  }

4) Ozone with SSL/TLS and Kerberos using password
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: json

  {
    "ozone_security_enabled": "true",
    "ozone_om_https_port": "9879",
    "ozone_ssl_keystore_location": "/opt/airflow/ssl/ozone-keystore.jks",
    "ozone_ssl_keystore_password": "<keystore-password>",
    "ozone_ssl_keystore_type": "JKS",
    "ozone_ssl_truststore_location": "/opt/airflow/ssl/ozone-truststore.jks",
    "ozone_ssl_truststore_password": "<truststore-password>",
    "ozone_ssl_truststore_type": "JKS",
    "hadoop_security_authentication": "kerberos",
    "kerberos_principal": "testuser@EXAMPLE.COM",
    "kerberos_password": "<kerberos-password>",
    "krb5_conf": "/opt/airflow/kerberos-config/krb5.conf",
    "ozone_conf_dir": "/opt/airflow/ozone-conf"
  }

Field-by-field explanation for SSL + Kerberos extra
----------------------------------------------------

``ozone_security_enabled``
    Accepted in connection extra. The provider does not pass this value,
    ``ozone_om_https_port``, or the ``ozone_ssl_*`` fields to the Ozone client.
    TLS is configured in ``ozone-site.xml`` on the worker.

``ozone_om_https_port``
    HTTPS port used by Ozone OM in your cluster (for example ``9879`` in local
    demo setups). The provider does not pass this value to the Ozone client.

``ozone_ssl_keystore_location`` / ``ozone_ssl_truststore_location``
    Absolute paths inside the Airflow worker runtime to keystore and truststore
    files. The provider does not pass these paths to the Ozone client.

``ozone_ssl_keystore_password`` / ``ozone_ssl_truststore_password``
    Passwords for the stores above. They are stored in the connection extra as
    plain strings and masked by Airflow. The whole connection can be kept in a
    secrets backend.

``ozone_ssl_keystore_type`` / ``ozone_ssl_truststore_type``
    Store format (typically ``JKS``). Must match how files were created.

``hadoop_security_authentication``
    Kerberos switch for provider runtime. Set exactly to ``"kerberos"`` to
    enable ``kinit``, the connection ticket cache, and Kerberos JVM flags.

``kerberos_principal``
    Principal used by tasks before CLI calls (for example
    ``testuser@EXAMPLE.COM``).

``kerberos_keytab``
    Absolute path to a keytab file inside the Airflow worker runtime.
    The file must exist and be readable by the task process. When both
    ``kerberos_keytab`` and ``kerberos_password`` are provided, the provider
    keeps the existing keytab-based flow.

``kerberos_password``
    Password for ``kerberos_principal``. Airflow masks this value. The provider
    uses the password only for ``kinit`` stdin and does not export it to the
    Ozone client environment.

``krb5_conf``
    Optional explicit path to ``krb5.conf``. Recommended in containerized runs
    to avoid relying on container-image defaults.

``ozone_conf_dir``
    Directory with Ozone/Hadoop client configs (usually ``ozone-site.xml`` and
    ``core-site.xml``). This is one of the most important fields: provider uses
    it to set ``OZONE_CONF_DIR`` and (when needed) ``HADOOP_CONF_DIR``.

Connection ``host`` and ``port`` are required. The provider does not pass them
to the Ozone client. The client takes the OM address from ``ozone-site.xml``
in ``ozone_conf_dir`` and from the URI in the task.

Common validation checklist for DAG developers
----------------------------------------------

* Paths in extra must be valid inside the worker runtime, not on your laptop.
* SSL store files and keytab files, when configured, must be mounted/readable
  for Airflow task user.
* Kerberos requires ``kerberos_principal`` plus either ``kerberos_keytab`` or
  ``kerberos_password``.
* ``ozone_conf_dir`` must contain config files pointing to real OM/SCM endpoints.

Why ``ozone_conf_dir`` is important
-----------------------------------

``ozone_conf_dir`` points to the directory inside the worker runtime where
Ozone/Hadoop client configs are available (usually ``ozone-site.xml`` and
``core-site.xml``).

The provider uses this value to prepare CLI runtime environment
(``OZONE_CONF_DIR`` and, when needed, ``HADOOP_CONF_DIR``), so ``ozone sh`` /
``ozone fs`` can resolve OM/SCM addresses and security policy.

If ``ozone_conf_dir`` is missing or points to the wrong path, commands may fail
(for example: unresolved endpoints, auth/security initialization failures, or
generic Ozone CLI connection errors). Connection host and port do not replace
that config.

HDFS DistCp transfer scope (when ``hdfs_conn_id`` is provided)
---------------------------------------------------------------

``HdfsToOzoneOperator`` reads HDFS-specific security keys from the connection referenced by
``hdfs_conn_id`` and applies them only to DistCp subprocess environment.

HDFS SSL keys:

* ``hdfs_ssl_enabled``
* ``dfs_encrypt_data_transfer``
* ``hdfs_ssl_keystore_location``
* ``hdfs_ssl_keystore_password``
* ``hdfs_ssl_truststore_location``
* ``hdfs_ssl_truststore_password``

HDFS Kerberos keys:

* ``hdfs_kerberos_enabled``
* ``hdfs_kerberos_principal``
* ``hdfs_kerberos_keytab``
* ``hdfs_kerberos_password``
* optional ``krb5_conf`` for explicit Kerberos config path
* optional ``hdfs_distcp_mapreduce_local`` to run DistCp through local MapReduce
  when no YARN/MapReduce cluster config is available on the worker
* optional ``hdfs_distcp_renewer_principal`` to pass a Kerberos renewer principal
  to DistCp delegation token setup

For HDFS DistCp Kerberos, provide ``hdfs_kerberos_principal`` plus either
``hdfs_kerberos_keytab`` or ``hdfs_kerberos_password``. When both credentials
are configured, the provider keeps the existing keytab-based flow. Passwords
are used only for ``kinit`` stdin and are not exported to the DistCp subprocess
environment.

Example HDFS Kerberos extra for ``HdfsToOzoneOperator`` using password:

.. code-block:: json

  {
    "hdfs_kerberos_enabled": "true",
    "hdfs_kerberos_principal": "hdfs@EXAMPLE.COM",
    "hdfs_kerberos_password": "<hdfs-kerberos-password>",
    "hdfs_distcp_mapreduce_local": "true",
    "hdfs_distcp_renewer_principal": "hdfs@EXAMPLE.COM",
    "krb5_conf": "/opt/airflow/kerberos-config/krb5.conf"
  }

Recommended runtime notes
-------------------------

* Set ``ozone_conf_dir`` explicitly in connection extra for plain/SSL/Kerberos modes.
* Keep all security-sensitive values in Airflow Connection/Secrets backend,
  not in DAG source code.
* Do not rely on key aliases: only canonical key names are supported.

Recommended Kerberos extra (explicit paths):

.. code-block:: json

  {
    "ozone_security_enabled": "true",
    "hadoop_security_authentication": "kerberos",
    "kerberos_principal": "testuser@EXAMPLE.COM",
    "kerberos_keytab": "/opt/airflow/keytabs/testuser.keytab",
    "krb5_conf": "/opt/airflow/kerberos-config/krb5.conf",
    "ozone_conf_dir": "/opt/airflow/ozone-conf"
  }

Recommended Kerberos extra (password in extra):

.. code-block:: json

  {
    "ozone_security_enabled": "true",
    "hadoop_security_authentication": "kerberos",
    "kerberos_principal": "testuser@EXAMPLE.COM",
    "kerberos_password": "<kerberos-password>",
    "krb5_conf": "/opt/airflow/kerberos-config/krb5.conf",
    "ozone_conf_dir": "/opt/airflow/ozone-conf"
  }

Upload/download size limit
--------------------------

The provider can limit payload and file transfers when ``max_content_size_bytes``
is set in the connection extra. There is no default cap. A value that is not a
positive integer is an error.

This value is read from ``OzoneConnSnapshot`` and is used by:

* ``OzoneUploadContentOperator``
* ``OzoneUploadFileOperator``
* ``OzoneDownloadFileOperator`` checks ``data_size`` only when a cap is set

Each of these operators also accepts an optional ``max_content_size_bytes`` parameter
to override the connection-level value for that task.

Testing connections in Airflow UI
---------------------------------

The ``ozone`` connection type implements ``test_connection()``:

* ``ozone``: runs a minimal CLI command against Ozone Manager
  and returns Airflow-compatible status/message.

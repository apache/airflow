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


.. NOTE TO CONTRIBUTORS:
   Please, only add notes to the Changelog just below the "Changelog" header when there are some breaking changes
   and you want to add an explanation to the users on how they are supposed to deal with them.
   The changelog is updated and maintained semi-automatically by release manager.

``apache-airflow-providers-clickhousedb``


Changelog
---------

2.0.0
.....

.. warning::
  ``ClickHouseHook`` now reuses one client per hook instance. ``get_conn()``, and so ``run()`` and
  ``SQLExecuteQueryOperator``, still opens a new ClickHouse session per connection, but the client
  from ``get_client()`` (also used by ``bulk_insert_rows()``) has no session. Pass
  ``client_kwargs={"autogenerate_session_id": True}`` to share one session across all calls
  (not thread-safe). Closing a connection returned by ``get_conn()`` no longer closes the client;
  call ``ClickHouseHook.close()`` or use the hook as a context manager to release it.
  ``ClickHouseHook.test_connection()`` closes the client when it finishes. Sessions are unreliable behind a
  load balancer and on ClickHouse Cloud; see the operator documentation.

.. note::
   A ``verify`` connection extra that is ``null`` or empty is now treated as not set, so TLS
   certificate verification uses its documented default and stays on. Previously such a value
   turned verification off. Set ``verify`` to ``false`` explicitly to turn verification off.

Breaking changes
~~~~~~~~~~~~~~~~

* ``Reuse ClickHouse client instead of reconnecting on every hook call (#72768)``

Bug Fixes
~~~~~~~~~

* ``Treat a null or empty ClickHouse verify extra as the default True (#79012)``
* ``Skip null ClickHouse tuning extras when building the SQLAlchemy URI (#78227)``

Doc-only
~~~~~~~~

* ``Normalize the license header format in the provider documentation files (#75838)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Prepare providers release 2026-12-01 (#77912)``
   * ``[main] Upgrade important CI environment (#76278)``

1.0.1
.....

Misc
~~~~

* ``Drop support for Python 3.10 (#74157)``
* ``Mark the ClickHouse provider as incubating (#69166)``

Doc-only
~~~~~~~~

* ``Update provider READMEs for the Python 3.11 baseline (#74158)``

.. Below changes are excluded from the changelog. Move them to
   appropriate section above if needed. Do not delete the lines(!):
   * ``Remove provider tests that restate 'template_fields' and other class constants (#74359)``
   * ``[main] Upgrade important CI environment (#73629)``
   * ``Revert "[main] Upgrade important CI environment (#73308)" (#73621)``
   * ``[main] Upgrade important CI environment (#73308)``
   * ``Prepare providers release 2026-08-18 (#71794)``
   * ``Adopt flit 4 as the provider distribution build backend (#71186)``
   * ``Prepare providers release 2026-08-06 (#71219)``
   * ``Prepare providers release 2026-08-01 (#70932)``
   * ``Prepare providers release 2026-07-22 (#70256)``
   * ``Fix ClickHouse test connection with newer clickhouse-connect (#70114)``
   * ``Fix inconsistency between generated provider docs and pyproject.toml (#68991)``

1.0.0
.....

Initial version of the provider.

Features
~~~~~~~~

* ``ClickHouseHook``: DB-API 2.0 hook backed by ``clickhouse-connect`` (HTTP interface).
  Extends :class:`~airflow.providers.common.sql.hooks.sql.DbApiHook`, enabling full
  compatibility with :class:`~airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator`,
  :class:`~airflow.providers.common.sql.sensors.sql.SqlSensor`, and other common-sql operators.

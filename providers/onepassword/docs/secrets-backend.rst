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

1Password Secrets Backend
=========================

Use a 1Password vault as the secrets backend for Apache Airflow to source Connections,
Variables and Configuration options. The backend reads through the
`1Password Python SDK <https://developer.1password.com/docs/sdks/>`__ and authenticates
with a `service account <https://developer.1password.com/docs/service-accounts/>`__.

Configuration
-------------

Create a service account with read access to the vault Airflow reads (and to each team's
vault, see `Multi-team Deployments`_), and make its token available to
Airflow in the ``OP_SERVICE_ACCOUNT_TOKEN`` environment variable. Then add to ``airflow.cfg``:

.. code-block:: ini

    [secrets]
    backend = airflow.providers.onepassword.secrets.onepassword.OnePasswordSecretsBackend
    backend_kwargs = {"vault": "Airflow"}

Or via environment variables:

.. code-block:: bash

    export AIRFLOW__SECRETS__BACKEND="airflow.providers.onepassword.secrets.onepassword.OnePasswordSecretsBackend"
    export AIRFLOW__SECRETS__BACKEND_KWARGS='{"vault": "Airflow"}'

Each option can also be set on its own, as ``AIRFLOW__SECRETS__BACKEND_KWARG__<NAME>``, for
example ``AIRFLOW__SECRETS__BACKEND_KWARG__CACHE_TTL_SECONDS=900``.

Passing ``service_account_token`` in ``backend_kwargs`` works, but the token is then stored in
``airflow.cfg`` and shown by ``airflow config get-value``. Prefer the environment variable.

Which Components Need the Token
-------------------------------

``[secrets] backend`` applies to every Airflow component, and a component configured with
this backend but without the token fails every lookup.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Component
     - Needs the token
   * - API server
     - Yes. It answers the connection and variable requests of tasks.
   * - Scheduler
     - Only if it reads a ``_secret`` configuration option or a connection from 1Password.
   * - Workers, Dag processor, triggerer
     - Only if they are to read 1Password themselves. They run Dag code and use
       ``[secrets] backend`` unless ``[workers] secrets_backend`` is set.

The processes that run Dag code can do with the token whatever the service account can: read
every vault it has access to, configuration secrets included. To keep the token away from
Dag code, give it to the API server only and set ``[workers] secrets_backend`` on the
workers, the Dag processor and the triggerer to a backend that needs no credential:

.. code-block:: bash

    export AIRFLOW__WORKERS__SECRETS_BACKEND="airflow.secrets.environment_variables.EnvironmentVariablesBackend"

Tasks then get connections and variables through the API server, which reads 1Password on
their behalf, and one cache serves all of them.

In this layout a worker looks in its own environment variables before it asks the API server,
as it does with every secrets backend. A connection or variable defined in a worker's
environment (``AIRFLOW_CONN_...``, ``AIRFLOW_VAR_...``) is therefore used in place of the one in
1Password, and nothing described in `When 1Password Cannot Answer`_ applies to it. Keep such
variables out of the worker environment for anything that is meant to come from 1Password.

``_secret`` configuration options always use
``[secrets] backend``; if you use them, consider a separate vault and service account for the
``airflow-config`` items, given to the server components only.

Item Naming Convention
----------------------

Items are looked up by title, ``<prefix><sep><key>``. Titles are not case-sensitive.

.. list-table::
   :header-rows: 1

   * - Type
     - Item title
   * - Connection ``postgres_default``
     - ``airflow-connections-postgres_default``
   * - Variable ``my_var``
     - ``airflow-variables-my_var``
   * - Config ``sql_alchemy_conn``
     - ``airflow-config-sql_alchemy_conn``

1Password secret references accept letters, digits, ``-``, ``_``, ``.`` and space. A
connection id, variable key or configuration key containing any other character, ``/``
included, is not looked up in 1Password and Airflow continues with its other backends. A
vault whose name contains other characters can be given by its ID.

Two items with the same title in the vault make the lookup fail: the backend does not pick one.

Storing Connections
-------------------

A connection item can take either of two forms.

**A serialized value.** A field labelled ``value`` holding an Airflow connection URI or JSON:

.. code-block:: text

    postgresql://user:pass@host:5432/mydb

.. code-block:: json

    {"conn_type": "postgres", "host": "db.example.com", "login": "user", "password": "pass", "port": 5432}

**Individual fields.** When ``value`` is absent or blank, the connection is built from the
fields 1Password's *Database* item type already has. The first label that is present wins:

.. list-table::
   :header-rows: 1

   * - Connection attribute
     - Field labels
   * - ``conn_type``
     - ``conn_type``, ``type``
   * - ``host``
     - ``server``, ``hostname``, ``host``
   * - ``port``
     - ``port``
   * - ``schema``
     - ``database``, ``schema``
   * - ``login``
     - ``username``, ``login``
   * - ``password``
     - ``password``
   * - ``extra``
     - ``extra``

The connection type is lower-cased, and the *Database* type names ``PostgreSQL`` and
``Microsoft SQL Server`` are translated to ``postgres`` and ``mssql``. An item that has some of these
fields but neither a ``value`` nor a connection type (a *Login* item, for example) fails the
lookup: it is taken to be misconfigured, not absent.
Set ``native_connection_fields`` to ``false`` to read ``value`` only.

Storing Variables and Configuration
-----------------------------------

Variables and configuration secrets are read from the ``value`` field of their item.

To read an Airflow option from 1Password, point its ``_secret`` variant at the key:

.. code-block:: ini

    [database]
    sql_alchemy_conn_secret = sql_alchemy_conn

This reads the item ``airflow-config-sql_alchemy_conn``.

When 1Password Cannot Answer
----------------------------

Airflow treats an exception from a secrets backend as "not found here" and moves on to the
next backend, so a copy of the secret in an environment variable or in the metadata
database is used instead, without notice. This backend separates the two cases:

* The item or field does not exist: the backend returns nothing and Airflow continues with
  its other backends.
* 1Password could not give a definite answer (missing or rejected token, timeout, rate limit,
  vault not accessible, two items with the same title, a connection item that cannot be
  turned into a connection, or any failure of the lookup itself): the backend raises an error derived from
  ``AirflowSecretsBackendAccessDenied``, which Airflow re-raises when it looks up a
  connection or a variable, and the lookup fails.

Two lookups in Airflow itself are outside this: the connection a worker uses for remote task
logging, and the check for an existing secret that Airflow makes before writing a connection
or variable to the metadata database. Both carry on when a secrets backend raises.

Set ``fall_through_on_error`` to ``true`` to have Airflow continue with its other backends in
the second case as well. Anyone who can make 1Password fail, by using up the rate limit for
example, can then make Airflow use the copy of a secret held in another backend.

Configuration options behave differently, and ``fall_through_on_error`` does not change it.
When a ``_secret`` option points at 1Password and 1Password cannot answer, Airflow raises a
configuration error, so a component that needs that option does not start. Airflow reads such
an option again each time it is used, so a running component fails the same way once the
cached value can no longer be used. When the item does not exist, Airflow uses the option's
default value.

After a call fails, lookups in that process fail immediately for the next 10 seconds rather
than calling 1Password again. While 1Password is failing, a cached answer, "not found"
included, is still used for up to ``max_stale_seconds`` beyond its normal lifetime. An answer
the process never had is not available, so a process started during an outage fails its
lookups.

When 1Password rejects the token, the process drops everything it has cached, so a revoked
token gives no further access once one lookup has been refused. A process that has to log in
again while 1Password is unreachable cannot tell that from a rejected token, and drops its
cached answers as well. A cached answer is also dropped when 1Password reports its item as
ambiguous or its vault as unreadable: an outage afterwards does not bring the old value back.

Changing or Revoking a Secret
-----------------------------

A process sees a changed or deleted item once its cached answer expires: after
``cache_ttl_seconds``, or after up to ``cache_ttl_seconds + max_stale_seconds`` if 1Password
is failing at the time. To cut off a leaked secret immediately, revoke it in the system it
belongs to, or restart the Airflow components.

To replace the service account token, create the new token, restart the components with it,
and then revoke the old one. A running process keeps using the token it started with.

Caching and Rate Limits
-----------------------

1Password limits how many reads a service account may make per hour and per day; see
`Service account rate limits <https://developer.1password.com/docs/service-accounts/rate-limits/>`__.
One lookup costs one read regardless of how many fields the item has. Each process caches
results, "not found" included, for ``cache_ttl_seconds`` (300 by default), so the cost grows
with the number of processes: every task process starts with an empty cache. A newly created
item can therefore take up to that long to be seen by a process that already looked for it.

A key that is not in 1Password costs a read as well, since Airflow asks this backend first.
As a guide, per hour:

* workers reading 1Password directly: (connections + variables a task uses) x task processes
  started;
* only the API server reading 1Password: distinct keys in use x (3600 / ``cache_ttl_seconds``)
  x API server processes.

With ``team_vault_template``, a key found in the shared vault costs two reads, one per vault.
Beyond a small deployment, let only the API server read 1Password and raise
``cache_ttl_seconds``.

Fetch secrets inside tasks rather than at the top level of a Dag file, which is parsed
repeatedly.

The Helper Process
------------------

The 1Password SDK is built on a native library that starts its own threads, and a request
made in a forked child of a process that already used it never returns. Airflow forks its
task and Dag-parsing processes. The backend therefore runs the SDK in a small child
process of its own (``python .../airflow/providers/onepassword/_sdk_helper.py``), started on
first use, one per Airflow process and service account token, and talks to it over pipes.
The token is passed in the helper's environment, not on its command line. The helper exits
when the process that started it does. A forked process that makes a lookup of its own starts
its own helper.

Multi-team Deployments
----------------------

By default the team of the Dag asking for a secret is ignored and every team reads the same
vault. Set ``team_vault_template`` to give each team a vault of its own:

.. code-block:: ini

    [secrets]
    backend_kwargs = {"vault": "Airflow-Shared", "team_vault_template": "Airflow-{team_name}"}

A lookup for team ``finance`` then searches the vault ``Airflow-finance`` first and
``Airflow-Shared`` second. A lookup without a team searches ``Airflow-Shared`` only. Because
the vault, not the item title, carries the team, a connection id cannot address another
team's secrets. Every team can read the shared vault.

The service account needs read access to every vault involved, so this separates teams only
where Dag code cannot reach the token: see `Which Components Need the Token`_.

A team vault that does not exist, or that the service account cannot read, is skipped with a
warning and the team reads the shared vault alone. 1Password does not say which of the two
it is, so a team whose vault was renamed or whose access was removed is treated the same way.
Set ``require_team_vault`` to ``true`` to fail the lookup instead. Any other problem in the
team vault, such as two items with the same title, fails the lookup.

Parameters
----------

.. list-table::
   :header-rows: 1
   :widths: 30 15 55

   * - Parameter
     - Default
     - Description
   * - ``vault``
     - (required)
     - Name or ID of the vault to read from
   * - ``service_account_token``
     - ``None``
     - Service account token; read from ``OP_SERVICE_ACCOUNT_TOKEN`` when not set
   * - ``connections_prefix``
     - ``airflow-connections``
     - Title prefix for connection items; ``null`` disables connection lookups
   * - ``variables_prefix``
     - ``airflow-variables``
     - Title prefix for variable items; ``null`` disables variable lookups
   * - ``config_prefix``
     - ``airflow-config``
     - Title prefix for configuration items; ``null`` disables configuration lookups
   * - ``sep``
     - ``-``
     - Separator between the prefix and the key
   * - ``value_field``
     - ``value``
     - Label of the field holding the serialized value
   * - ``native_connection_fields``
     - ``true``
     - Build a connection from individual fields when ``value_field`` is absent or blank
   * - ``team_vault_template``
     - ``None``
     - Vault name for a team; must contain ``{team_name}``
   * - ``require_team_vault``
     - ``false``
     - Fail a team's lookup when its vault does not exist or cannot be read
   * - ``cache_ttl_seconds``
     - ``300``
     - Lifetime of a cached result in a process; ``0`` disables caching
   * - ``max_stale_seconds``
     - ``3600``
     - How long past its lifetime a cached answer is used while 1Password is failing
   * - ``fall_through_on_error``
     - ``false``
     - Let Airflow use its other backends when 1Password cannot answer
   * - ``timeout``
     - ``30``
     - Seconds to wait for 1Password on each call, helper start and login included

The three prefixes must not overlap: with ``variables_prefix`` set to ``airflow``, the
variable ``config-x`` would be the configuration item ``airflow-config-x``.

Limitations
-----------

* The backend authenticates with a service account token, which is a long-lived credential:
  give the service account read access to the Airflow vault only, deliver the token through
  your platform's secret store, and rotate it periodically. 1Password's token-free workload
  identity (Credential Broker, in public preview) is not yet available in the 1Password Python
  SDK and is therefore not supported. 1Password Connect servers are not supported either.
* The SDK ships a compiled library for macOS, Windows and Linux images based on the GNU C
  library. It does not run on Alpine images.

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

.. _howto/connection:modal:

Modal Connection
================

The `Modal <https://modal.com/>`__ connection type holds a Modal API token or Modal OAuth
client credentials and, optionally, the Modal environment to work in.
:class:`~airflow.providers.modal.hooks.modal.ModalHook` turns it into a ``modal.Client`` that
other Modal SDK calls accept through their ``client=`` argument.

Default Connection IDs
----------------------

The Modal hook points to the ``modal_default`` connection by default.

Configuring the Connection
--------------------------

Token ID (login)
    The Modal token id (``ak-...``). Create one in the Modal dashboard under *Settings > API
    Tokens*, or with ``modal token new``.

Token Secret (password)
    The Modal token secret (``as-...``) that pairs with the token id.

Extra (optional)
    A JSON dictionary. These keys are recognized:

    * ``environment``: the Modal `environment <https://modal.com/docs/guide/environments>`__
      (for example ``main`` or ``dev``) that ``ModalHook.lookup_app`` scopes app lookups to.
      Sandboxes inherit the environment from their app. When unset, the Modal SDK resolves it
      from ``MODAL_ENVIRONMENT`` or the active profile in ``~/.modal.toml``.
    * ``oauth_refresh_token``, ``oauth_client_id``, and one of ``oauth_client_secret`` or
      ``oauth_private_key``: Modal OAuth client credentials, see
      :ref:`howto/connection:modal:oauth`.

    The Modal *workspace* is not a connection field: Modal derives it from the credentials.

.. _howto/connection:modal:oauth:

OAuth client credentials
------------------------

Modal has a second way to authenticate a client, meant for managing Modal on behalf of
another user: an OAuth refresh token together with the id of a Modal-issued OAuth client and
the credential the client authenticates with. Use it when you were given those values instead
of an API token. Leave Token ID and Token Secret empty and set, in the extra:

``oauth_refresh_token``
    The refresh token that Modal's token endpoint returned.

``oauth_client_id``
    The Modal-issued OAuth client id (``oc-...``).

and exactly one of:

``oauth_client_secret``
    The Modal-issued OAuth client secret (``ov-...``). Needs modal older than 1.7.0, which
    removed client-secret authentication.

``oauth_private_key``
    The OAuth client's RSA private key, PEM-encoded, not encrypted and at least 2048 bits, with
    literal newlines or newlines escaped as ``\n``. Needs modal 1.6.3 or later. Modal calls
    this value ``oauth_jwt_key``.

The hook passes them to ``modal.Client.from_oauth_credentials``. It raises when both a client
secret and a private key are set, or when the installed modal version does not support the
one that is set. Airflow encrypts the whole extra at rest, and masks the refresh token, the
client secret and the private key in logs and when the connection is read back through the
REST API.

The hook reads the refresh token from the connection and never writes one back. If Modal
issues you a new refresh token, update the connection.

Testing an OAuth connection from the UI or with ``airflow connections test`` leaves one open
client behind per test in the process that ran it, until that process exits. The Modal SDK
can open and close a throwaway client only for an API token, and before 1.6.4 has no public
way to close any other client. Testing an API token connection does not have this cost.

Credential precedence
---------------------

The hook resolves credentials in this order:

1. Token id and secret on the connection. The client is built from exactly those, so a
   worker that also has ``MODAL_TOKEN_ID`` in its environment still uses the connection.
2. The OAuth fields in the extra (refresh token, client id, and a client secret or a private
   key), with Token ID and Token Secret empty. The client is built from exactly those.
3. A connection with no credential field set, or no ``modal_default`` connection at all.
   The Modal SDK's own resolution applies: ``MODAL_TOKEN_ID`` / ``MODAL_TOKEN_SECRET``, or
   ``MODAL_OAUTH_REFRESH_TOKEN`` / ``MODAL_OAUTH_CLIENT_ID`` with ``MODAL_OAUTH_CLIENT_SECRET``
   or ``MODAL_OAUTH_JWT_KEY``,
   from the environment, then the active profile in ``~/.modal.toml``. This keeps a worker
   that already ran ``modal token new`` working without any Airflow configuration.
4. Anything in between. The hook raises when exactly one of the two token fields is set,
   when the OAuth fields are incomplete, when both ``oauth_client_secret`` and
   ``oauth_private_key`` are set, or when a token field and an OAuth field are both set: a half-filled connection is a misconfiguration, and falling back to
   ambient credentials would hide it.

A connection id other than ``modal_default`` that does not exist is always an error, since
the author named it on purpose.

Examples
--------

Environment variable, JSON form:

.. code-block:: bash

    export AIRFLOW_CONN_MODAL_DEFAULT='{"conn_type": "modal", "login": "ak-...", "password": "as-...", "extra": {"environment": "main"}}'

URI form:

.. code-block:: bash

    export AIRFLOW_CONN_MODAL_DEFAULT='modal://ak-...:as-...@?environment=main'

OAuth client credentials with a private key, JSON form:

.. code-block:: bash

    export AIRFLOW_CONN_MODAL_DEFAULT='{"conn_type": "modal", "extra": {"oauth_refresh_token": "...", "oauth_client_id": "oc-...", "oauth_private_key": "<content of the PEM-encoded private key>", "environment": "main"}}'

OAuth client credentials with a client secret (modal older than 1.7.0), JSON form:

.. code-block:: bash

    export AIRFLOW_CONN_MODAL_DEFAULT='{"conn_type": "modal", "extra": {"oauth_refresh_token": "...", "oauth_client_id": "oc-...", "oauth_client_secret": "ov-...", "environment": "main"}}'

For invoking deployed functions and running sandboxes through the hook, see :doc:`usage`.

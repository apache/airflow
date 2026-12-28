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

===========================
OpenID Connect auth manager
===========================

.. warning::
  The OpenID Connect auth manager is experimental. Its behaviour and configuration may change without
  warning in a minor release of the provider.

The OpenID Connect auth manager logs users in to Airflow with an OpenID Connect provider and gives them
an Airflow role based on the groups or roles in their ID token. The
:doc:`AD FS auth manager <apache-airflow-providers-microsoft-identity:auth-manager/index>` of the Microsoft identity provider is
built on it.

.. toctree::
    :maxdepth: 1

    permissions
    validation

.. note::
  The OpenID Connect auth manager needs Airflow 3.0 or later, while the other parts of the standard
  provider also work with Airflow 2.11. On Airflow 2, importing
  ``airflow.providers.standard.auth_manager.oidc`` raises
  ``AirflowOptionalProviderFeatureException``. Some features need a later Airflow version, as noted
  below and in :doc:`permissions`.

.. note::
  The OpenID Connect auth manager needs the ``oidc`` extra of the standard provider, which installs
  ``pyjwt[crypto]`` and ``requests``:

  .. code-block:: bash

      pip install 'apache-airflow-providers-standard[oidc]'

  Without them, importing ``airflow.providers.standard.auth_manager.oidc`` raises
  ``AirflowOptionalProviderFeatureException``.

.. note::
  It follows OpenID Connect Core 1.0, Discovery 1.0 and RP-Initiated Logout 1.0 and is meant to work
  with any provider implementing them. It has been validated against Keycloak 26.2.5 (see
  :ref:`oidc-auth-manager-keycloak`) and, through the AD FS auth manager, against Microsoft AD FS.
  Test it with your provider before relying on it, and report problems on the Airflow issue tracker.
  The checks run before each release are listed in :doc:`validation`.

Configuration
-------------

.. note::
  These configuration options must be set on the hosts running the Airflow API server.

.. code-block:: ini

  [core]
  auth_manager = airflow.providers.standard.auth_manager.oidc.oidc_auth_manager.OidcAuthManager

The options are set in the ``[oidc_auth_manager]`` section, or with environment variables named
``AIRFLOW__OIDC_AUTH_MANAGER__<OPTION_NAME>``. All options are described in the
:doc:`configuration reference <../../configurations-ref>`.

Register Airflow in the provider as a confidential client (with a secret) or a public client (without
one; PKCE is used in both cases), with the redirect URIs ``<base_url>/auth/login_callback`` and
``<base_url>/auth/logout_callback``, where ``<base_url>`` is ``[api] base_url``, which must be set.

Required options:

* ``issuer``: the issuer of the provider. The discovery document is read from
  ``<issuer>/.well-known/openid-configuration`` and its ``issuer`` value must be identical.
* ``client_id``: the client identifier of Airflow in the provider.
* ``role_mapping``: a JSON object mapping group or role claim values to Airflow roles, see
  :doc:`permissions`. It is optional when ``team_role_mapping`` (multi-team mode) or
  ``resource_role_mapping`` is set.

Claims are read from the ID token only, so the provider must put the user name and the groups or roles
in it. By default the user name is the first of ``preferred_username``, ``email`` and ``sub``
(``username_claims``) and the groups or roles are read from ``roles`` and ``groups``
(``roles_claims``). A claim name missing from the token is read as a dot-separated path in nested
claims, for example ``roles_claims = realm_access.roles``.

A user whose ID token holds none of the mapped values is refused at login with a ``403`` response,
and the API server logs the values it read from the token (``unmapped claim values``). An empty list
there means that the provider does not put the claims named in ``roles_claims`` in the ID token.

.. _oidc-auth-manager-keycloak:

Example: Keycloak
-----------------

The settings below were validated with Keycloak 26.2.5 and a newly created realm: realm roles
assigned to the users, and a confidential client with the standard flow, the two redirect URIs above
and the client scopes that Keycloak gives a new client.

Such a client puts the realm roles in the access token only, under ``realm_access.roles``. With the
default options, or with only ``roles_claims = realm_access.roles``, the login is therefore refused
with ``403``. Either of the two settings below puts the realm roles in the ID token.

Without any change in Keycloak, request the ``microprofile-jwt`` scope, which is an optional scope of
a new client. It adds a ``groups`` claim holding the realm roles (not the Keycloak groups) to the ID
token, and the default ``roles_claims`` reads it:

.. code-block:: ini

  [api]
  base_url = https://airflow.example.com

  [oidc_auth_manager]
  issuer = https://keycloak.example.com/realms/airflow
  client_id = airflow
  client_secret = <secret>
  scope = openid profile email microprofile-jwt
  role_mapping = {"airflow-admin": "ADMIN", "airflow-op": "OP", "airflow-user": "USER", "airflow-viewer": "VIEWER"}

Or make Keycloak add ``realm_access.roles`` to the ID token and read that path:

* in the realm, under *Client scopes*, *roles*, *Mappers*, *realm roles*, switch on *Add to ID token*.
  This applies to every client of the realm that has the ``roles`` scope;
* or, to change only the Airflow client, add a mapper of type *User Realm Role* to its dedicated scope,
  with *Token Claim Name* ``realm_access.roles`` and *Add to ID token* switched on.

.. code-block:: ini

  [oidc_auth_manager]
  issuer = https://keycloak.example.com/realms/airflow
  client_id = airflow
  client_secret = <secret>
  roles_claims = realm_access.roles
  role_mapping = {"airflow-admin": "ADMIN", "airflow-op": "OP", "airflow-user": "USER", "airflow-viewer": "VIEWER"}

With each of these settings, users were given the role mapped to their realm role, a user without a
mapped role was refused, and logging out of Airflow ended the Keycloak session and returned to Airflow
without a confirmation page.

How it works
------------

* The API server runs the OpenID Connect authorization code flow with PKCE, a ``state`` value bound to
  the browser and a ``nonce``. The authorization code is redeemed by the API server, so the token
  endpoint does not need to allow cross-origin requests.
* All endpoints are read from the discovery document, which is cached once validated.
* The ID token is validated: signature against the signing keys published at ``jwks_uri``, issuer,
  audience (``client_id``), expiry and nonce. The accepted signature algorithms are the asymmetric ones
  (RSA, RSA-PSS, ECDSA and EdDSA) among those the discovery document advertises in
  ``id_token_signing_alg_values_supported``, or RS256 when it advertises none. A token is verified with
  the algorithm of the signing key it names, never with an HMAC algorithm or ``none``.
* The user name and the Airflow role are read from the validated ID token. The user information
  endpoint is not used.
* The role is resolved once, at login, and stored in the Airflow token. Authorization decisions do not
  call the provider.
* At logout, the user is redirected to the ``end_session_endpoint`` of the provider, if it advertises
  one, which also ends its single sign-on session (unless ``logout_from_idp`` is disabled).

Limitations
-----------

* Changes to the groups of a user apply at the next login. The Airflow token stays valid for
  ``[api_auth] jwt_expiration_time`` (24 hours by default); lower it to apply such changes sooner.
* Before Airflow 3.2, logging out deletes the Airflow token cookie but does not revoke the token,
  which stays valid until it expires.
* Airflow keeps the ID token in a cookie to send it back at logout, and does not keep an ID token
  longer than 3800 characters. Issue only the groups used by the mappings.
* Claims are not read from the user information endpoint or from access tokens.
* There is no machine-to-machine token route yet: a service or a CI job cannot exchange client
  credentials, user credentials or a token of the provider for an Airflow API token. Such a route,
  like the client credentials route of the Keycloak auth manager, is planned as a follow-up. Until
  then, from Airflow 3.2, a logged-in user can generate an API token in the Airflow UI; it carries the
  roles of that user and is valid for ``[api_auth] jwt_expiration_time``. On Airflow 3.0 and 3.1 there
  is no way to get an API token with this auth manager.

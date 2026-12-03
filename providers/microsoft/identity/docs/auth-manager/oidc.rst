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
  The OpenID Connect auth manager is in incubation. Its behaviour and configuration may change without
  warning until version 1.0.0 of the provider.

The OpenID Connect auth manager logs users in to Airflow with an OpenID Connect provider and gives them
an Airflow role based on the groups or roles in their ID token. The
:doc:`AD FS auth manager <index>` is built on it.

.. note::
  It follows OpenID Connect Core 1.0, Discovery 1.0 and RP-Initiated Logout 1.0 and is meant to work
  with any provider implementing them. It has only been validated against Microsoft AD FS so far,
  through the AD FS auth manager. Test it with your provider before relying on it, and report
  problems on the Airflow issue tracker.

Configuration
-------------

.. note::
  These configuration options must be set on the hosts running the Airflow API server.

.. code-block:: ini

  [core]
  auth_manager = airflow.providers.microsoft.identity.auth_manager.oidc_auth_manager.OidcAuthManager

The options are set in the ``[oidc_auth_manager]`` section, or with environment variables named
``AIRFLOW__OIDC_AUTH_MANAGER__<OPTION_NAME>``. All options are described in the
:doc:`configuration reference <../configurations-ref>`.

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
claims, so Keycloak realm roles are read with ``roles_claims = realm_access.roles``.

Example, for a Keycloak realm (not validated yet):

.. code-block:: ini

  [api]
  base_url = https://airflow.example.com

  [oidc_auth_manager]
  issuer = https://keycloak.example.com/realms/airflow
  client_id = airflow
  client_secret = <secret>
  roles_claims = realm_access.roles
  role_mapping = {"airflow-admin": "ADMIN", "airflow-op": "OP", "airflow-user": "USER", "airflow-viewer": "VIEWER"}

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
* There is no endpoint to exchange provider credentials or tokens for an Airflow API token yet.

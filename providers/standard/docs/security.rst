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

.. include:: /../../../devel-common/src/sphinx_exts/includes/security.rst


Securing the OpenID Connect auth manager
========================================

The options below are in the ``[oidc_auth_manager]`` section for the OpenID Connect auth manager, and
in the section of each auth manager built on it, such as ``[adfs_auth_manager]`` for the AD FS auth
manager of the Microsoft identity provider. They are written ``[<section>]`` here.

* ``[<section>] client_secret`` is a sensitive option. Provide it through a secrets backend or an
  environment variable such as ``AIRFLOW__OIDC_AUTH_MANAGER__CLIENT_SECRET`` rather than in
  ``airflow.cfg``.
* TLS verification of the connections to the identity provider cannot be disabled. When its
  certificate is issued by an internal certificate authority, set ``[<section>] ca_bundle_path`` to a
  CA bundle containing that authority.
* Set ``[api] base_url`` to the public URL of Airflow. The redirect URIs sent to the identity provider
  are built from it rather than from the ``Host`` header of the request.

See :doc:`auth-manager/oidc/index` for how tokens are validated.

Cookies
-------

The login routes of the OpenID Connect auth manager set the cookies below. ``<prefix>`` is ``_oidc``
for the OpenID Connect auth manager; auth managers built on it use their own, such as ``_adfs``. All of them are set on the Airflow
cookie path (the path of ``[api] base_url`` from Airflow 3.1.8, ``/`` before) and deleted at logout.

They are ``Secure`` when the API server sees the request as ``https``, or when ``[api] ssl_cert`` is
set. Behind a proxy terminating TLS, the API server sees ``http`` unless it trusts the forwarded
headers of the proxy (``X-Forwarded-Proto``), so make it trust them, or the cookies are sent without
``Secure``.

==========================  ===========================  ========  ==================================
Cookie                      ``HttpOnly``                 SameSite  Set, and lifetime
==========================  ===========================  ========  ==================================
``<prefix>_auth_request``   yes                          ``Lax``   By ``/auth/login``, holding the
                                                                   ``state``, ``nonce`` and PKCE
                                                                   verifier of the login in progress.
                                                                   Expires after 5 minutes, deleted
                                                                   by the login callback.
``_token``                  from Airflow 3.1.1 (before,  ``Lax``   By the login callback, holding the
                            the UI reads it)                       Airflow token. Session cookie; the
                                                                   token itself expires after
                                                                   ``[api_auth] jwt_expiration_time``.
                                                                   When Airflow refreshes the token,
                                                                   it sets the cookie again with its
                                                                   own attributes.
``<prefix>_id_token``       yes                          ``Lax``   By the login callback, holding the
                                                                   ID token sent back as
                                                                   ``id_token_hint`` at logout.
                                                                   Session cookie. Not set when
                                                                   ``logout_from_idp`` is disabled or
                                                                   the ID token is longer than 3800
                                                                   characters.
==========================  ===========================  ========  ==================================

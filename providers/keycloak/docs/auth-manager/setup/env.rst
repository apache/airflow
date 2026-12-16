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

============================
Setup a Keycloak environment
============================

To use the Keycloak auth manager, you must have a running Keycloak environment.
This is where you define users, groups, roles, and permissions.
Airflow delegates all authentication and authorization operations to Keycloak, querying it for every access decision.

If you don't have a Keycloak environment set up, please refer to the `official Keycloak documentation <https://www.keycloak.org/guides>`__ for installation and configuration guidance.

Set the decision strategy of the client
---------------------------------------

The Airflow permissions only work when the decision strategy of the client is ``Affirmative``. The
``create-all``, ``create-permissions`` and ``create-team`` commands of the Airflow CLI set it for you (see
:doc:`/auth-manager/manage/permissions`). This setting applies to the whole client, including custom permissions.

If you do not use these commands, set it yourself: in the Keycloak console, open the Airflow client, then
``Authorization``, ``Settings``, and set ``Decision strategy`` to ``Affirmative``. With ``Unanimous``, the Keycloak
default, a permission that does not grant access to a role denies it, even when another permission grants it.

Setup and run Keycloak with Breeze (local development)
------------------------------------------------------

Run ``breeze start-airflow --backend postgres --auth-manager KeycloakAuthManager``. Breeze starts Keycloak in a
separate container, creates an ``airflow`` realm and client in it, and configures Airflow to use the Keycloak auth
manager with them. The Keycloak admin console is available at http://localhost:48080/.

Breeze does not create the Airflow permissions or any user. Run
``airflow keycloak-auth-manager create-all --username admin --password admin`` inside Breeze to create the
permissions, see :doc:`/auth-manager/manage/permissions`, then create a user in the realm.
See the `Breeze Keycloak guide <https://github.com/apache/airflow/blob/main/contributing-docs/21_keycloak_client_settings.rst>`__
for details.

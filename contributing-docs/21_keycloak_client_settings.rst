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

Setting up Keycloak Client for Breeze
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
Run ``breeze start-airflow --backend postgres --auth-manager KeycloakAuthManager`` to develop Airflow with the
Keycloak auth manager. Keycloak only works with the Postgres backend.

The ``--auth-manager KeycloakAuthManager`` option turns on the ``keycloak`` integration, so you do not need
to pass ``--integration keycloak`` as well. The integration starts Keycloak in a separate container, with its
admin console at ``http://localhost:48080/`` (Keycloak admin user ``admin``, password ``admin``), and
creates the ``airflow`` realm with an ``airflow`` client, whose secret is ``airflow-client-secret``. The
client has client authentication, authorization and the device authorization grant turned on, and accepts
redirects to ``http://localhost:28080/*`` and to the loopback callbacks used by command-line clients.

The auth manager option then configures Airflow to use that realm and client, with the browser and device
code logins of command-line clients turned on (``cli_authorization_code_enabled`` and
``cli_device_code_enabled``). If you pass
``--integration keycloak`` with another auth manager, Breeze starts and sets up Keycloak, but Airflow keeps
the auth manager you chose.

The JWT bearer grant on ``/auth/token`` (``jwt_federated_client_ids``) does not work in Breeze and returns 403.
Keycloak issues tokens for ``http://localhost:48080/realms/airflow``, but Airflow reaches Keycloak at
``http://keycloak:48080`` and expects that host in the issuer.

Keycloak stores the realm in the Breeze Postgres database. Breeze creates the realm only when it does not
exist yet, so the changes you make in the admin console are kept until you run ``breeze down``, which removes
the database volume unless you pass ``--preserve-volumes``.

Because an existing realm is left unchanged, a realm kept with ``--preserve-volumes`` keeps the settings it was
created with. Its client only accepts redirects to the Airflow port that was used when it was created, and an
``airflow`` realm that you created by hand keeps its own client secret, which Airflow does not know. If
logins fail after you change the port or after you switch to ``--auth-manager KeycloakAuthManager``, run
``breeze down`` to remove the database volume so that Breeze creates the realm again.

If the Keycloak container keeps restarting, or the admin console never becomes available, the setup of the
realm or the client failed. The container restarts until the setup succeeds. Its logs, shown by
``docker logs`` for the Keycloak container (``docker ps`` lists it), contain an ``ERROR:`` line that names
the step that failed.

Breeze does not create the Airflow scopes, resources, roles and permissions, nor any user. Two accounts are
involved: the Keycloak admin account (``admin`` / ``admin``), which belongs to the Keycloak administration
realm and only manages Keycloak, and the Airflow user that you create in the ``airflow`` realm and log in to
Airflow with. To create them:

1. Run this command inside Breeze. It logs in with the Keycloak admin account and creates the scopes,
   resources, roles and permissions in the ``airflow`` realm:

   .. code-block:: bash

     airflow keycloak-auth-manager create-all --username admin --password admin

2. Open the admin console at ``http://localhost:48080/`` and log in with ``admin`` / ``admin``.
3. Select the ``airflow`` realm in the realm selector at the top left. The console opens on the Keycloak
   administration realm, not on the ``airflow`` realm.
4. Open **Users** and create a user.
5. Open the **Credentials** tab of the user, click **Set password**, and turn off **Temporary** unless you
   want to change the password at the first login.
6. Open the **Role mapping** tab, click **Assign role**, switch the filter to **Filter by clients**, and
   select a role of the ``airflow`` client, such as ``Admin``.
7. Log in to Airflow at ``http://localhost:28080`` with that user.

See
`Manage permissions <https://airflow.apache.org/docs/apache-airflow-providers-keycloak/stable/auth-manager/manage/permissions.html>`__
for the options of ``create-all``, for example to set up multi-team Airflow.

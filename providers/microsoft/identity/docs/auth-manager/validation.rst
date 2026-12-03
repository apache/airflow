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

================================
Pre-release validation checklist
================================

The auth managers of this provider talk to an identity provider that the Airflow CI does not run, so
the unit tests cannot cover a complete login. Before voting on a release candidate of this provider,
its stewards install the release candidate on a released Airflow version and run the checks below by
hand, against a Microsoft AD FS farm with the AD FS auth manager. They post the result of each check
on the vote thread of the release candidate, with the versions of Airflow and of the identity provider
used.

Anyone can run the same checks against another OpenID Connect provider with the
:doc:`OpenID Connect auth manager <oidc>`.

Checklist
---------

#. **Login.** Opening Airflow without a session redirects to the identity provider and, once
   authenticated, back to Airflow. The Airflow UI shows the expected user name. A callback
   with a modified ``state`` value is refused with ``403``.
#. **Role mapping.** A user in a group mapped by ``role_mapping`` to each of ``VIEWER``, ``USER``,
   ``OP`` and ``ADMIN`` gets that role: for example, a ``VIEWER`` gets ``403`` on
   ``GET /api/v2/connections`` and does not see *Connections* in the menu, and an ``ADMIN`` gets
   ``200``. A user in no mapped group is refused at login with ``403`` when ``default_role`` is empty.
#. **Team mapping.** With ``[core] multi_team`` enabled and ``team_role_mapping`` set, a member of the
   group of one team sees the Dags of that team only, with the mapped role, and a user with the global
   ``ADMIN`` role sees the Dags of every team.
#. **Per-resource grants.** With ``resource_role_mapping`` set, a user whose only access comes from a
   grant on a Dag ID pattern sees the matching Dags only, can do on them what the role of the grant
   allows and nothing more, and, from Airflow 3.2, the same holds for a grant on connections,
   variables or pools.
#. **Logout.** Logging out of Airflow redirects to the logout endpoint of the identity provider and
   back to Airflow. The Airflow cookies are deleted and the next login asks for credentials again.
   From Airflow 3.2, the Airflow token used before the logout is refused.
#. **API call with a UI-generated token.** From Airflow 3.2, a token generated in the Airflow UI by a
   logged-in user, sent as ``Authorization: Bearer <token>`` without cookies, gives that user's
   access to the REST API: ``200`` on ``GET /api/v2/dags``, and ``403`` on ``GET /api/v2/connections``
   for a ``VIEWER``.
#. **Cookie attributes.** The Airflow token cookie and the ``<prefix>_auth_request`` and
   ``<prefix>_id_token`` cookies are set with the attributes described in :doc:`../security`
   (``HttpOnly``, ``SameSite=Lax`` and, over ``https``, ``Secure``), and are deleted at logout.
#. **Run against AD FS.** The checks above are run with the AD FS auth manager against AD FS on a
   supported Windows Server version, with the ``allatclaims`` scope and, if the deployment uses it,
   the ``resource`` option. The Windows Server version is given with the result.

Validated identity providers
----------------------------

==========================  =======================  ============================================
Identity provider           Auth manager             Notes
==========================  =======================  ============================================
Microsoft AD FS             AD FS auth manager       Checked by the stewards on each release
                                                     candidate, see above.
Keycloak 26.2.5             OpenID Connect auth      Login, role mapping, logout, API call with a
                            manager                  UI-generated token and cookie attributes,
                                                     with Airflow 3.4.0 and the settings in
                                                     :ref:`oidc-auth-manager-keycloak`. Not run
                                                     on each release candidate.
==========================  =======================  ============================================

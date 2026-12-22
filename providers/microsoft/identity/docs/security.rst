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

.. include:: /../../../../devel-common/src/sphinx_exts/includes/security.rst


Securing the AD FS auth manager
===============================

The AD FS auth manager is the OpenID Connect auth manager of the standard provider with AD FS
defaults, so the advice in
:doc:`securing the OpenID Connect auth manager <apache-airflow-providers-standard:security>` applies,
with the options in the ``[adfs_auth_manager]`` section.

* ``[adfs_auth_manager] client_secret`` is a sensitive option. Provide it through a secrets backend or
  the ``AIRFLOW__ADFS_AUTH_MANAGER__CLIENT_SECRET`` environment variable rather than in
  ``airflow.cfg``.
* The login routes set the cookies described there with the ``_adfs`` prefix: ``_adfs_auth_request``
  and ``_adfs_id_token``, next to the Airflow ``_token`` cookie.

See :doc:`auth-manager/index` for how AD FS tokens are validated.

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

The AD FS auth manager talks to an identity provider that the Airflow CI does not run, so the unit
tests cannot cover a complete login. Before voting on a release candidate of this provider, its
stewards install the release candidate on a released Airflow version and run, by hand, the checks of
the :doc:`checklist of the OpenID Connect auth manager <apache-airflow-providers-standard:auth-manager/oidc/validation>` with the
AD FS auth manager against a Microsoft AD FS farm. They post the result of each check on the vote
thread of the release candidate, with the versions of Airflow, of the standard provider and of
Windows Server used.

In addition to those checks:

#. **Run against AD FS.** The checks are run against AD FS on a supported Windows Server version,
   with the ``allatclaims`` scope and, if the deployment uses it, the ``resource`` option.
#. **Cookie names.** The ``<prefix>`` of the ``<prefix>_auth_request`` and ``<prefix>_id_token``
   cookies is ``_adfs``.

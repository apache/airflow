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

Upgrade guide for apache-airflow-providers-amazon package
---------------------------------------------------------

This page explains how to adapt Dags and custom code to deprecations in the Amazon provider, grouped by
the major version that removes the deprecated behaviour. It covers the deprecations whose warning links
here. Older deprecations explain what to use instead in the warning itself. See
:doc:`deprecation-policy` for how deprecations and removals are released.

Before upgrading to a new major version
```````````````````````````````````````

1. Upgrade to the latest release of the major version you already use.
2. Look for ``AirflowProviderDeprecationWarning`` in the Dag processing logs and the task logs, and make the
   change that each warning describes.
3. Read the :doc:`changelog <changelog>` of the new major version. It also lists the changes that had no
   warning before them.
4. Upgrade to the new major version.

Upgrading to 10.0.0
```````````````````

No deprecation links here yet.

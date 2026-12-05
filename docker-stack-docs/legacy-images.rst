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

.. _image-legacy-flavor:

Legacy images
=============

Since Airflow 3.5.0 the ``legacy`` image flavor - Python compiled from python.org sources on Debian 12
"bookworm", the way the images were built before Airflow 3.4.0 - is no longer built, and the
``Dockerfile`` cannot build it any more. The community never published ``legacy`` images.

For the 3.4.x line, the ``Dockerfile.PROD`` of Airflow 3.4 can still build them - see the
`Airflow 3.4 documentation of the legacy images <https://airflow.apache.org/docs/docker-stack/3.4.0/legacy-images.html>`_.

If your image relies on something that changed with the hardened base or with Debian trixie, see
:ref:`image-hardened-base` and :ref:`image-debian-trixie` for what to adapt.

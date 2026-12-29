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

``apache-airflow-providers-datalab``
====================================

The ``datalab`` provider connects Airflow to `Datalab <https://www.datalab.to/>`__, an API that
converts documents to markdown, HTML, JSON or chunks, extracts structured data from them, splits
them into sections, and runs saved document pipelines.

* Operators send a document to Datalab, wait for the result on a worker or in the triggerer, and
  push a small summary to XCom. See :doc:`operators`.
* The ``datalab`` connection type holds the API key. See :doc:`connections`.
* :class:`~airflow.providers.datalab.hooks.datalab.DatalabHook` turns that connection into a
  client of the `Datalab Python SDK <https://github.com/datalab-to/sdk>`__, for anything the
  operators don't cover. ``DatalabHook.get_conn()`` returns a ``datalab_sdk.DatalabClient``, and
  ``await DatalabHook.get_async_conn()`` returns a new ``datalab_sdk.AsyncDatalabClient``.

The hook always passes the connection's API key and host to the SDK, so a task never runs under
credentials that happen to be set on the worker.

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Basics

    Home <self>
    Changelog <changelog>
    Security <security>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Guides

    Connection types <connections>
    Operators <operators>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Resources

    Python API <_api/airflow/providers/datalab/index>
    PyPI Repository <https://pypi.org/project/apache-airflow-providers-datalab/>
    Installing from sources <installing-providers-from-sources>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: System tests

    System Tests <_api/tests/system/datalab/index>
    System Test Repository <https://github.com/apache-airflow-datalab/datalab-airflow-system-tests>

.. THE REMAINDER OF THE FILE IS AUTOMATICALLY GENERATED. IT WILL BE OVERWRITTEN AT RELEASE TIME!


.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Commits

    Detailed list of commits <commits>


apache-airflow-providers-datalab package
------------------------------------------------------

`Datalab <https://www.datalab.to/>`__ provider for Apache Airflow.
Operators that convert documents, extract structured data from them, split them into
segments and run Datalab pipelines, and a hook that turns the ``datalab`` connection into
an authenticated client of the `Datalab Python SDK <https://github.com/datalab-to/sdk>`__.


Release: 0.1.0

Provider package
----------------

This package is for the ``datalab`` provider.
All classes for this package are included in the ``airflow.providers.datalab`` python package.

Installation
------------

You can install this package on top of an existing Airflow installation via
``pip install apache-airflow-providers-datalab``.
For the minimum Airflow version supported, see ``Requirements`` below.

Requirements
------------

The minimum Apache Airflow version supported by this provider distribution is ``2.11.0``.

==========================================  ==================
PIP package                                 Version required
==========================================  ==================
``apache-airflow``                          ``>=2.11.0``
``apache-airflow-providers-common-compat``  ``>=1.24.0``
``datalab-python-sdk``                      ``>=0.17.0``
==========================================  ==================

Downloading official packages
-----------------------------

You can download officially released packages and verify their checksums and signatures from the
`Official Apache Download site <https://downloads.apache.org/airflow/providers/>`_

* `The apache-airflow-providers-datalab 0.1.0 sdist package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_datalab-0.1.0.tar.gz>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_datalab-0.1.0.tar.gz.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_datalab-0.1.0.tar.gz.sha512>`__)
* `The apache-airflow-providers-datalab 0.1.0 wheel package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_datalab-0.1.0-py3-none-any.whl>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_datalab-0.1.0-py3-none-any.whl.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_datalab-0.1.0-py3-none-any.whl.sha512>`__)

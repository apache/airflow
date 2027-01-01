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

``apache-airflow-providers-apache-arrow``
=========================================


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
    :caption: References

    Python API <_api/airflow/providers/apache/arrow/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: System tests

    System Tests <_api/tests/system/apache/arrow/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Resources

    PyPI Repository <https://pypi.org/project/apache-airflow-providers-apache-arrow/>
    Example Dags <https://github.com/apache/airflow/tree/providers-apache-arrow/|version|/providers/apache/arrow/tests/system/apache/arrow>
    Installing from sources <installing-providers-from-sources>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Guides

    Connection types <connections/adbc>
    Using AdbcHook <operators>

.. THE REMAINDER OF THE FILE IS AUTOMATICALLY GENERATED. IT WILL BE OVERWRITTEN AT RELEASE TIME!


.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Commits

    Detailed list of commits <commits>


apache-airflow-providers-apache-arrow package
------------------------------------------------------

`Apache Arrow <https://arrow.apache.org/>`__ provider for Airflow. Offers ``AdbcHook``,
a general-purpose hook that connects to any database supported by an
`Arrow Database Connectivity (ADBC) <https://arrow.apache.org/adbc/>`__ driver
(PostgreSQL, SQLite, DuckDB, Snowflake, BigQuery, Flight SQL, and more) and transfers data
as columnar Arrow ``RecordBatch`` objects for efficient, zero-copy bulk loads.


Release: 0.2.0

Provider package
----------------

This package is for the ``apache.arrow`` provider.
All classes for this package are included in the ``airflow.providers.apache.arrow`` python package.

Installation
------------

You can install this package on top of an existing Airflow installation via
``pip install apache-airflow-providers-apache-arrow``.
For the minimum Airflow version supported, see ``Requirements`` below.

Requirements
------------

The minimum Apache Airflow version supported by this provider distribution is ``2.11.0``.

=======================================  ======================================
PIP package                              Version required
=======================================  ======================================
``apache-airflow``                       ``>=2.11.0``
``apache-airflow-providers-common-sql``  ``>=1.28.2``
``adbc-driver-manager``                  ``>=1.7.0``
``more-itertools``                       ``>=9.0.0``
``pyarrow``                              ``>=16.1.0; python_version < "3.13"``
``pyarrow``                              ``>=18.0.0; python_version >= "3.13"``
``pyarrow``                              ``>=26.0.0; python_version == "3.15"``
=======================================  ======================================

Optional dependencies
---------------------

These extras install optional third-party libraries that enable additional features of the provider.
Install them when installing from PyPI. For example:

.. code-block:: bash

    pip install apache-airflow-providers-apache-arrow[sqlite]


==============  =====================================================================================================================================================================
Extra           Dependencies
==============  =====================================================================================================================================================================
``sqlite``      ``adbc-driver-sqlite>=1.7.0``
``snowflake``   ``adbc-driver-snowflake>=1.7.0``
``bigquery``    ``adbc-driver-bigquery>=1.7.0``
``flightsql``   ``adbc-driver-flightsql>=1.7.0``
``postgresql``  ``adbc-driver-postgresql>=1.7.0``
``all``         ``adbc-driver-sqlite>=1.7.0``, ``adbc-driver-snowflake>=1.7.0``, ``adbc-driver-bigquery>=1.7.0``, ``adbc-driver-flightsql>=1.7.0``, ``adbc-driver-postgresql>=1.7.0``
==============  =====================================================================================================================================================================

Downloading official packages
-----------------------------

You can download officially released packages and verify their checksums and signatures from the
`Official Apache Download site <https://downloads.apache.org/airflow/providers/>`_

* `The apache-airflow-providers-apache-arrow 0.2.0 sdist package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_apache_arrow-0.2.0.tar.gz>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_apache_arrow-0.2.0.tar.gz.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_apache_arrow-0.2.0.tar.gz.sha512>`__)
* `The apache-airflow-providers-apache-arrow 0.2.0 wheel package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_apache_arrow-0.2.0-py3-none-any.whl>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_apache_arrow-0.2.0-py3-none-any.whl.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_apache_arrow-0.2.0-py3-none-any.whl.sha512>`__)

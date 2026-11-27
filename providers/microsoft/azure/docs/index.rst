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

``apache-airflow-providers-microsoft-azure``
============================================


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

    Bundles <bundles/index>
    Connection types <connections/index>
    Email backend <email-backend>
    Message queues <message-queues/index>
    Notifications <notifications/index>
    Operators <operators/index>
    Transfers <transfer/index>
    Filesystems <filesystems/index>
    Secrets backends <secrets-backends/azure-key-vault>
    Logging for Tasks <logging/index>
    Sensors <sensors/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: References

    Configuration <configurations-ref>
    Python API <_api/airflow/providers/microsoft/azure/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: System tests

    System Tests <_api/tests/system/microsoft/azure/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Resources

    Example Dags <https://github.com/apache/airflow/tree/providers-microsoft-azure/|version|/providers/microsoft/azure/tests/system/microsoft/azure>
    PyPI Repository <https://pypi.org/project/apache-airflow-providers-microsoft-azure/>
    Installing from sources <installing-providers-from-sources>

.. THE REMAINDER OF THE FILE IS AUTOMATICALLY GENERATED. IT WILL BE OVERWRITTEN AT RELEASE TIME!


.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Commits

    Detailed list of commits <commits>


apache-airflow-providers-microsoft-azure package
------------------------------------------------------

`Microsoft Azure <https://azure.microsoft.com/>`__


Release: 15.6.0

Provider package
----------------

This package is for the ``microsoft.azure`` provider.
All classes for this package are included in the ``airflow.providers.microsoft.azure`` python package.

Installation
------------

You can install this package on top of an existing Airflow installation via
``pip install apache-airflow-providers-microsoft-azure``.
For the minimum Airflow version supported, see ``Requirements`` below.

Requirements
------------

The minimum Apache Airflow version supported by this provider distribution is ``2.11.0``.

==========================================  =====================
PIP package                                 Version required
==========================================  =====================
``apache-airflow``                          ``>=2.11.0``
``apache-airflow-providers-common-compat``  ``>=1.24.0``
``adlfs``                                   ``>=2026.5.0``
``aiohttp``                                 ``>=3.14.0``
``azure-batch``                             ``>=15.1.0``
``azure-ai-projects``                       ``>=2.3.0``
``azure-common``                            ``>=1.1.28``
``azure-cosmos``                            ``>=4.16.1``
``azure-mgmt-cosmosdb``                     ``>=9.9.0``
``azure-datalake-store``                    ``>=1.0.1``
``azure-identity``                          ``>=1.25.3``
``azure-keyvault-secrets``                  ``>=4.11.0``
``azure-search-documents``                  ``>=11.6.0,!=12.0.0``
``azure-storage-blob``                      ``>=12.30.0``
``azure-mgmt-storage``                      ``>=25.0.0``
``azure-storage-file-share``                ``>=12.26.0``
``azure-servicebus``                        ``>=7.14.3``
``azure-synapse-spark``                     ``>=0.7.0``
``azure-synapse-artifacts``                 ``>=0.22.0``
``azure-storage-file-datalake``             ``>=12.25.0``
``azure-kusto-data``                        ``>=4.1.0,!=5.0.0``
``azure-mgmt-datafactory``                  ``>=10.0.0``
``azure-mgmt-containerregistry``            ``>=15.0.0``
``azure-mgmt-compute``                      ``>=38.1.0``
``azure-mgmt-containerinstance``            ``>=11.0.0``
``msgraph-core``                            ``>=1.3.3``
``msgraphfs``                               ``>=0.3.0``
``microsoft-kiota-http``                    ``<1.13.0,>=1.9.4``
``microsoft-kiota-serialization-json``      ``>=1.9.4``
``microsoft-kiota-serialization-text``      ``>=1.9.4``
``microsoft-kiota-abstractions``            ``>=1.9.4,<2.0.0``
``microsoft-kiota-authentication-azure``    ``>=1.9.4,<2.0.0``
``msrestazure``                             ``>=0.6.4.post1``
==========================================  =====================

Optional cross provider package dependencies
--------------------------------------------

Those are dependencies that might be needed in order to use all the features of the package.
You need to install the specified provider distributions in order to use them.

You can install such cross-provider dependencies when installing from PyPI. For example:

.. code-block:: bash

    pip install apache-airflow-providers-microsoft-azure[amazon]


========================================================================================================================  ====================
Dependent package                                                                                                         Extra
========================================================================================================================  ====================
`apache-airflow-providers-amazon <https://airflow.apache.org/docs/apache-airflow-providers-amazon>`_                      ``amazon``
`apache-airflow-providers-common-messaging <https://airflow.apache.org/docs/apache-airflow-providers-common-messaging>`_  ``common.messaging``
`apache-airflow-providers-common-sql <https://airflow.apache.org/docs/apache-airflow-providers-common-sql>`_              ``common.sql``
`apache-airflow-providers-duckdb <https://airflow.apache.org/docs/apache-airflow-providers-duckdb>`_                      ``duckdb``
`apache-airflow-providers-google <https://airflow.apache.org/docs/apache-airflow-providers-google>`_                      ``google``
`apache-airflow-providers-openlineage <https://airflow.apache.org/docs/apache-airflow-providers-openlineage>`_            ``openlineage``
`apache-airflow-providers-oracle-oracledb <https://airflow.apache.org/docs/apache-airflow-providers-oracle-oracledb>`_    ``oracle.oracledb``
`apache-airflow-providers-sftp <https://airflow.apache.org/docs/apache-airflow-providers-sftp>`_                          ``sftp``
========================================================================================================================  ====================

Optional dependencies
---------------------

These extras install optional third-party libraries that enable additional features of the provider.
Install them when installing from PyPI. For example:

.. code-block:: bash

    pip install apache-airflow-providers-microsoft-azure[amazon]


================================================  ===============================================================================
Extra                                             Dependencies
================================================  ===============================================================================
``amazon``                                        ``apache-airflow-providers-amazon``
``oracle`` (deprecated, use ``oracle.oracledb``)  ``apache-airflow-providers-oracle>=4.8.0``
``sftp``                                          ``apache-airflow-providers-sftp``
``common.messaging``                              ``apache-airflow-providers-common-messaging>=2.0.0``
``google``                                        ``apache-airflow-providers-google``
``openlineage``                                   ``apache-airflow-providers-openlineage>=2.3.0``
``duckdb``                                        ``apache-airflow-providers-duckdb>=0.1.0``
``oracle.oracledb``                               ``apache-airflow-providers-oracle-oracledb``
``datafusion``                                    ``datafusion>=50.0.0,<52.0.0``, ``apache-airflow-providers-common-sql>=1.33.0``
``common.sql``                                    ``apache-airflow-providers-common-sql``
================================================  ===============================================================================

Downloading official packages
-----------------------------

You can download officially released packages and verify their checksums and signatures from the
`Official Apache Download site <https://downloads.apache.org/airflow/providers/>`_

* `The apache-airflow-providers-microsoft-azure 15.6.0 sdist package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_microsoft_azure-15.6.0.tar.gz>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_microsoft_azure-15.6.0.tar.gz.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_microsoft_azure-15.6.0.tar.gz.sha512>`__)
* `The apache-airflow-providers-microsoft-azure 15.6.0 wheel package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_microsoft_azure-15.6.0-py3-none-any.whl>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_microsoft_azure-15.6.0-py3-none-any.whl.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_microsoft_azure-15.6.0-py3-none-any.whl.sha512>`__)

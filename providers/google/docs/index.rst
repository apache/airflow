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

``apache-airflow-providers-google``
===================================


.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Basics

    Home <self>
    Changelog <changelog>
    Security <security>
    Deprecation policy <deprecation-policy>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Guides

    Bundles <bundles/index>
    Connection types <connections/index>
    Logging handlers <logging/index>
    Message queues <message-queues/index>
    Secrets backends <secrets-backends/google-cloud-secret-manager-backend>
    API Authentication backend <api-auth-backend/google-openid>
    Operators <operators/index>
    Sensors <sensors/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: References

    Python API <_api/airflow/providers/google/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: System tests

    System Tests <_api/tests/system/google/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Resources

    Example Dags <example-dags>
    PyPI Repository <https://pypi.org/project/apache-airflow-providers-google/>
    Installing from sources <installing-providers-from-sources>

.. THE REMAINDER OF THE FILE IS AUTOMATICALLY GENERATED. IT WILL BE OVERWRITTEN AT RELEASE TIME!


.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Commits

    Detailed list of commits <commits>


apache-airflow-providers-google package
------------------------------------------------------

Google services including:

  - `Google Ads <https://ads.google.com/>`__
  - `Google Cloud (GCP) <https://cloud.google.com/>`__
  - `Google Firebase <https://firebase.google.com/>`__
  - `Google LevelDB <https://github.com/google/leveldb/>`__
  - `Google Marketing Platform <https://marketingplatform.google.com/>`__
  - `Google Workspace <https://workspace.google.com/>`__ (formerly Google Suite)


Release: 23.3.0

Provider package
----------------

This package is for the ``google`` provider.
All classes for this package are included in the ``airflow.providers.google`` python package.

Installation
------------

You can install this package on top of an existing Airflow installation via
``pip install apache-airflow-providers-google``.
For the minimum Airflow version supported, see ``Requirements`` below.

Requirements
------------

The minimum Apache Airflow version supported by this provider distribution is ``2.11.0``.

==========================================  ==================================================================
PIP package                                 Version required
==========================================  ==================================================================
``apache-airflow``                          ``>=2.11.0``
``apache-airflow-providers-common-compat``  ``>=1.24.0``
``apache-airflow-providers-common-sql``     ``>=1.32.0``
``asgiref``                                 ``>=3.5.2; python_version < "3.14"``
``asgiref``                                 ``>=3.11.1; python_version >= "3.14"``
``dill``                                    ``>=0.2.3``
``gcloud-aio-auth``                         ``>=5.2.0``
``gcloud-aio-bigquery``                     ``>=6.1.2``
``gcloud-aio-storage``                      ``>=9.0.0``
``gcsfs``                                   ``>=2023.10.0``
``google-ads``                              ``>=26.0.0,!=28.0.0.post2``
``google-analytics-admin``                  ``>=0.9.0``
``google-api-core``                         ``>=2.30.3``
``google-api-python-client``                ``>=2.198.0``
``google-auth``                             ``>=2.29.0``
``google-auth-httplib2``                    ``>=0.0.1``
``google-genai``                            ``>=2.8.0``
``google-cloud-aiplatform``                 ``>=1.164.0``
``jsonschema``                              ``>=4.19.1``
``pyyaml``                                  ``>=6.0.3``
``ruamel.yaml``                             ``>=0.18.0``
``scikit-learn``                            ``>=1.4.2; python_version < "3.13"``
``scikit-learn``                            ``>=1.5.2; python_version >= "3.13" and python_version < "3.14"``
``scikit-learn``                            ``>=1.7.2; python_version >= "3.14"``
``tqdm``                                    ``>=4.67.1``
``ray[default]``                            ``>=2.42.0; python_version < "3.13"``
``ray[default]``                            ``>=2.49.0; python_version >= "3.13" and python_version < "3.14"``
``ray[default]``                            ``>=2.55.0; python_version >= "3.14" and python_version < "3.15"``
``google-cloud-bigquery-storage``           ``>=2.39.0; python_version < "3.13"``
``google-cloud-bigquery-storage``           ``>=2.39.0; python_version >= "3.13"``
``google-cloud-alloydb``                    ``>=0.11.0``
``google-cloud-bigquery``                   ``>=3.42.1``
``google-cloud-bigquery-datatransfer``      ``>=3.23.0``
``google-cloud-bigtable``                   ``>=2.40.0``
``google-cloud-build``                      ``>=3.38.0``
``google-cloud-compute``                    ``>=1.49.0``
``google-cloud-container``                  ``>=2.65.0``
``google-cloud-dataflow-client``            ``>=0.13.0``
``google-cloud-dataform``                   ``>=0.11.1``
``google-cloud-dataplex``                   ``>=2.20.0``
``google-cloud-dataproc``                   ``>=5.32.0``
``google-cloud-dataproc-metastore``         ``>=1.23.0``
``google-cloud-dlp``                        ``>=3.38.0``
``google-cloud-kms``                        ``>=3.14.0``
``google-cloud-language``                   ``>=2.21.0``
``google-cloud-logging``                    ``>=3.16.0``
``google-cloud-managedkafka``               ``>=0.4.1``
``google-cloud-memcache``                   ``>=1.16.0``
``google-cloud-monitoring``                 ``>=2.31.0``
``google-cloud-orchestration-airflow``      ``>=1.22.0``
``google-cloud-os-login``                   ``>=2.22.0``
``google-cloud-pubsub``                     ``>=2.39.0``
``google-cloud-redis``                      ``>=2.22.0``
``google-cloud-secret-manager``             ``>=2.29.0``
``google-cloud-spanner``                    ``>=3.69.0``
``google-cloud-speech``                     ``>=2.40.0``
``google-cloud-storage``                    ``>=3.12.0``
``google-cloud-storage-transfer``           ``>=1.21.0``
``google-cloud-tasks``                      ``>=2.23.0``
``google-cloud-texttospeech``               ``>=2.37.0``
``google-cloud-translate``                  ``>=3.27.0``
``google-cloud-videointelligence``          ``>=2.20.0``
``google-cloud-vision``                     ``>=3.15.0``
``google-cloud-workflows``                  ``>=1.23.0``
``google-cloud-run``                        ``>=0.16.1``
``google-cloud-batch``                      ``>=0.22.0``
``httpx2``                                  ``>=2.0.0``
``looker-sdk``                              ``>=22.4.0,!=24.18.0``
``pandas-gbq``                              ``>=0.7.0``
``pandas``                                  ``>=2.1.2; python_version < "3.13"``
``pandas``                                  ``>=2.2.3; python_version >= "3.13" and python_version < "3.14"``
``pandas``                                  ``>=2.3.3; python_version >= "3.14"``
``proto-plus``                              ``>=1.26.0``
``pyarrow``                                 ``>=18.0.0; python_version < "3.14"``
``pyarrow``                                 ``>=22.0.0; python_version >= "3.14"``
``pydantic``                                ``>=2.13.1; python_version >= "3.14"``
``python-slugify``                          ``>=7.0.0``
``sqlalchemy-bigquery``                     ``>=1.2.1``
``sqlalchemy-spanner``                      ``>=1.6.2``
``tenacity``                                ``>=8.3.0``
``immutabledict``                           ``>=4.2.0``
``deprecated``                              ``>=1.2.13``
==========================================  ==================================================================

Optional cross provider package dependencies
--------------------------------------------

Those are dependencies that might be needed in order to use all the features of the package.
You need to install the specified provider distributions in order to use them.

You can install such cross-provider dependencies when installing from PyPI. For example:

.. code-block:: bash

    pip install apache-airflow-providers-google[amazon]


========================================================================================================================  ====================
Dependent package                                                                                                         Extra
========================================================================================================================  ====================
`apache-airflow-providers-amazon <https://airflow.apache.org/docs/apache-airflow-providers-amazon>`_                      ``amazon``
`apache-airflow-providers-apache-beam <https://airflow.apache.org/docs/apache-airflow-providers-apache-beam>`_            ``apache.beam``
`apache-airflow-providers-apache-cassandra <https://airflow.apache.org/docs/apache-airflow-providers-apache-cassandra>`_  ``apache.cassandra``
`apache-airflow-providers-cncf-kubernetes <https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes>`_    ``cncf.kubernetes``
`apache-airflow-providers-common-ai <https://airflow.apache.org/docs/apache-airflow-providers-common-ai>`_                ``common.ai``
`apache-airflow-providers-common-messaging <https://airflow.apache.org/docs/apache-airflow-providers-common-messaging>`_  ``common.messaging``
`apache-airflow-providers-facebook <https://airflow.apache.org/docs/apache-airflow-providers-facebook>`_                  ``facebook``
`apache-airflow-providers-http <https://airflow.apache.org/docs/apache-airflow-providers-http>`_                          ``http``
`apache-airflow-providers-microsoft-azure <https://airflow.apache.org/docs/apache-airflow-providers-microsoft-azure>`_    ``microsoft.azure``
`apache-airflow-providers-microsoft-mssql <https://airflow.apache.org/docs/apache-airflow-providers-microsoft-mssql>`_    ``microsoft.mssql``
`apache-airflow-providers-mongo <https://airflow.apache.org/docs/apache-airflow-providers-mongo>`_                        ``mongo``
`apache-airflow-providers-mysql <https://airflow.apache.org/docs/apache-airflow-providers-mysql>`_                        ``mysql``
`apache-airflow-providers-openlineage <https://airflow.apache.org/docs/apache-airflow-providers-openlineage>`_            ``openlineage``
`apache-airflow-providers-oracle-oracledb <https://airflow.apache.org/docs/apache-airflow-providers-oracle-oracledb>`_    ``oracle.oracledb``
`apache-airflow-providers-postgres <https://airflow.apache.org/docs/apache-airflow-providers-postgres>`_                  ``postgres``
`apache-airflow-providers-presto <https://airflow.apache.org/docs/apache-airflow-providers-presto>`_                      ``presto``
`apache-airflow-providers-salesforce <https://airflow.apache.org/docs/apache-airflow-providers-salesforce>`_              ``salesforce``
`apache-airflow-providers-sftp <https://airflow.apache.org/docs/apache-airflow-providers-sftp>`_                          ``sftp``
`apache-airflow-providers-ssh <https://airflow.apache.org/docs/apache-airflow-providers-ssh>`_                            ``ssh``
`apache-airflow-providers-standard <https://airflow.apache.org/docs/apache-airflow-providers-standard>`_                  ``standard``
`apache-airflow-providers-trino <https://airflow.apache.org/docs/apache-airflow-providers-trino>`_                        ``trino``
========================================================================================================================  ====================

Optional dependencies
---------------------

These extras install optional third-party libraries that enable additional features of the provider.
Install them when installing from PyPI. For example:

.. code-block:: bash

    pip install apache-airflow-providers-google[apache.beam]


================================================  ====================================================================================================
Extra                                             Dependencies
================================================  ====================================================================================================
``apache.beam``                                   ``apache-airflow-providers-apache-beam>=6.2.2; python_version != "3.15"``
``cncf.kubernetes``                               ``apache-airflow-providers-cncf-kubernetes>=11.1.0``
``fab``                                           ``apache-airflow-providers-fab>=2.0.0``
``leveldb``                                       ``plyvel>=1.5.1; python_version < '3.13'``
``oracle`` (deprecated, use ``oracle.oracledb``)  ``apache-airflow-providers-oracle>=4.8.0``
``facebook``                                      ``apache-airflow-providers-facebook>=2.2.0``
``amazon``                                        ``apache-airflow-providers-amazon>=2.6.0``
``apache.cassandra``                              ``apache-airflow-providers-apache-cassandra; python_version != "3.14" and python_version != "3.15"``
``microsoft.azure``                               ``apache-airflow-providers-microsoft-azure>=13.0.0; python_version != "3.15"``
``microsoft.mssql``                               ``apache-airflow-providers-microsoft-mssql``
``mongo``                                         ``apache-airflow-providers-mongo; python_version != "3.15"``
``mysql``                                         ``apache-airflow-providers-mysql``
``openlineage``                                   ``apache-airflow-providers-openlineage``
``postgres``                                      ``apache-airflow-providers-postgres``
``presto``                                        ``apache-airflow-providers-presto; python_version != "3.15"``
``salesforce``                                    ``apache-airflow-providers-salesforce; python_version != "3.15"``
``sftp``                                          ``apache-airflow-providers-sftp>=5.3.3``
``ssh``                                           ``apache-airflow-providers-ssh``
``trino``                                         ``apache-airflow-providers-trino; python_version != "3.15"``
``http``                                          ``apache-airflow-providers-http``
``standard``                                      ``apache-airflow-providers-standard``
``common.ai``                                     ``apache-airflow-providers-common-ai>=0.11.0``
``common.messaging``                              ``apache-airflow-providers-common-messaging>=2.0.0``
``datafusion``                                    ``datafusion>=50.0.0,<52.0.0``, ``apache-airflow-providers-common-sql>=1.33.0``
``oracle.oracledb``                               ``apache-airflow-providers-oracle-oracledb``
================================================  ====================================================================================================

Downloading official packages
-----------------------------

You can download officially released packages and verify their checksums and signatures from the
`Official Apache Download site <https://downloads.apache.org/airflow/providers/>`_

* `The apache-airflow-providers-google 23.3.0 sdist package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_google-23.3.0.tar.gz>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_google-23.3.0.tar.gz.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_google-23.3.0.tar.gz.sha512>`__)
* `The apache-airflow-providers-google 23.3.0 wheel package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_google-23.3.0-py3-none-any.whl>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_google-23.3.0-py3-none-any.whl.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_google-23.3.0-py3-none-any.whl.sha512>`__)

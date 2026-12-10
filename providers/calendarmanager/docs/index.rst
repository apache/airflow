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

``apache-airflow-providers-calendarmanager``
======================================================

Timetables that fill gaps for business use cases needing scheduling outside of cron — the n-th business day of a
period, days of a month counted from either end, every N weeks, a steady N-minute pace across hours, irregular times — with holiday
calendars, any time zone and safe handling of daylight-saving changes. The Timetable designer page in the Airflow UI
builds, previews and saves named schedules and holiday rules that Dags then use by name.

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

    Timetables <timetables>
    Timetable designer <timetable_designer>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: References

    Python API <_api/airflow/providers/calendarmanager/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: System tests

    System Tests <_api/tests/system/calendarmanager/index>

.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Resources

    PyPI Repository <https://pypi.org/project/apache-airflow-providers-calendarmanager/>
    Installing from sources <installing-providers-from-sources>

Airflow version compatibility
-----------------------------

This provider needs Airflow 3.4 or later. It keeps schedules and holidays in its own tables of the metadata
database, which Airflow 3.4 finds from the provider's metadata, and the Timetable designer page is a React plugin.
Run ``airflow db migrate`` after installing or upgrading it, so that the tables exist.

.. THE REMAINDER OF THE FILE IS AUTOMATICALLY GENERATED. IT WILL BE OVERWRITTEN AT RELEASE TIME!


.. toctree::
    :hidden:
    :maxdepth: 1
    :caption: Commits

    Detailed list of commits <commits>


apache-airflow-providers-calendarmanager package
------------------------------------------------------

Calendar timetables for business use cases that need scheduling outside of cron (n-th business day,
days counted from the end of a period, every N weeks, a steady pace across hours), with time zones, DST,
and fixed, lunar, Hebrew-calendar and solar-term holidays. The timetables avoid the race between the
scheduler and the Dag processor. A Timetable designer page in the Airflow UI lets users build, preview and
manage named schedules that Dags use by name.


Release: 0.1.0

Provider package
----------------

This package is for the ``calendarmanager`` provider.
All classes for this package are included in the ``airflow.providers.calendarmanager`` python package.

Installation
------------

You can install this package on top of an existing Airflow installation via
``pip install apache-airflow-providers-calendarmanager``.
For the minimum Airflow version supported, see ``Requirements`` below.

Requirements
------------

The minimum Apache Airflow version supported by this provider distribution is ``3.4.0``.

==========================================  ==================
PIP package                                 Version required
==========================================  ==================
``apache-airflow``                          ``>=3.4.0``
``apache-airflow-providers-common-compat``  ``>=1.22.0``
``pendulum``                                ``>=3.0.0``
``python-dateutil``                         ``>=2.8.0``
``pandas``                                  ``>=2.1.2``
==========================================  ==================

Downloading official packages
-----------------------------

You can download officially released packages and verify their checksums and signatures from the
`Official Apache Download site <https://downloads.apache.org/airflow/providers/>`_

* `The apache-airflow-providers-calendarmanager 0.1.0 sdist package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_calendarmanager-0.1.0.tar.gz>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_calendarmanager-0.1.0.tar.gz.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_calendarmanager-0.1.0.tar.gz.sha512>`__)
* `The apache-airflow-providers-calendarmanager 0.1.0 wheel package <https://downloads.apache.org/airflow/providers/apache_airflow_providers_calendarmanager-0.1.0-py3-none-any.whl>`_ (`asc <https://downloads.apache.org/airflow/providers/apache_airflow_providers_calendarmanager-0.1.0-py3-none-any.whl.asc>`__, `sha512 <https://downloads.apache.org/airflow/providers/apache_airflow_providers_calendarmanager-0.1.0-py3-none-any.whl.sha512>`__)

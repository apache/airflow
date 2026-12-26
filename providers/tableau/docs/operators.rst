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



.. _howto/operator:TableauOperator:

TableauOperator
===============

Use the :class:`~airflow.providers.tableau.operators.TableauOperator` to execute
Tableau server client python commands in a `Tableau <https://tableau.github.io/server-client-python/docs/api-ref>`__.


Using the Operator
^^^^^^^^^^^^^^^^^^

| **resource**: The name of the resource to use. **str**
| **method**: The name of the resource's method to execute. **str**
| **find**: The reference of resource that will receive the action. **str**
| **match_with**: The resource field name to be matched with find parameter. If several resources match, ``delete`` and ``remove`` fail and the other methods use the first one. **str** - Default: **id**
| **site_id**: The id of the site where the workbook belongs to. **str** - Default: **None**
| **blocking_refresh**: By default the extract refresh will be blocking means it will wait until it has finished. **bool** - Default: **True**
| **check_interval**: time in seconds that the job should wait in between each instance state checks until operation is completed. **float** - Default: **20**
| **timeout**: maximum total time in seconds to wait for a blocking refresh before giving up with a ``TimeoutError``. **float** - Default: **None** (wait indefinitely)
| **exponential_backoff**: grow the wait between status checks by 50% each time, starting from ``check_interval``, instead of staying fixed. **bool** - Default: **False**
| **max_check_interval**: maximum interval in seconds between two consecutive status checks when ``exponential_backoff`` is enabled. **float** - Default: **None** (uncapped)
| **skip_on_conflict**: When ``True``, treat a Tableau ``409093 Resource Conflict`` error while triggering a refresh or running an extract refresh task (a refresh/run for the same resource is already queued or running) as a skipped task instead of a failure. Applies when ``method="refresh"`` and when ``method="run"`` on ``tasks``. **bool** - Default: **False**
| **tableau_conn_id**: The credentials to authenticate to the Tableau Server. **str** - Default: **tableau_default**
|
|



.. list-table:: Available methods by resource
   :widths: 15 15
   :header-rows: 1

   * - Resource
     - Methods
   * - **datasources**
     - ``delete``, ``refresh``
   * - **groups**
     - ``delete``
   * - **projects**
     - ``delete``
   * - **schedules**
     - ``delete``
   * - **sites**
     - ``delete``
   * - **subscriptions**
     - ``delete``
   * - **tasks**
     - ``delete``, ``run``
   * - **users**
     - ``remove``
   * - **workbooks**
     - ``delete``, ``refresh``


An example usage of the TableauOperator is as follows:

.. exampleinclude:: /../../tableau/tests/system/tableau/example_tableau.py
    :language: python
    :start-after: [START howto_operator_tableau]
    :end-before: [END howto_operator_tableau]

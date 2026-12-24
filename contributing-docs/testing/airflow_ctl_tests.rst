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

Airflow Ctl (airflowctl) Tests
===============================

This document describes how to run tests for the Airflow Ctl (airflowctl) command-line tool.

Similar to other integration tests, the Airflow Ctl tests are run in the Breeze environment.
The tests use the `Docker Compose configuration <../../airflow-core/docs/howto/docker-compose/docker-compose.yaml>`__
to run a complete Airflow environment.
These tests run on a scheduled basis in CI and can also be run locally using Breeze.
We have them to ensure the ``airflowctl`` tool is working as expected and interacting with Airflow instances correctly.
You can find the ``airflowctl`` integration tests in
`airflow-ctl-tests/tests/airflowctl_tests <../../airflow-ctl-tests/tests/airflowctl_tests/>`__.

.. note::

   The integration tests ensure that the ``airflowctl`` tool behaves as expected when interacting with Airflow instances.
   They validate the tool's functionality in a controlled environment, providing confidence in its reliability.

Running Airflow Ctl Tests with Breeze
-------------------------------------

Firstly, checkout the tag or branch you want to run the tests on.
Then, you can run the tests using the following command:

.. code-block:: bash

   breeze testing airflow-ctl-integration-tests

.. note::

   The above command runs the integration tests for ``airflowctl`` in the Breeze environment.
   Ensure that the correct tag or branch is checked out before executing the tests.

To check that the current ``airflowctl`` still works with an older Airflow server, add ``--airflow-version``.
The tests then run against the released ``apache/airflow:<version>-python<python>`` image instead of the
PROD image built locally, as CI does for the two newest Airflow minor versions in
``PROVIDERS_COMPATIBILITY_TESTS_MATRIX``:

.. code-block:: bash

   breeze testing airflow-ctl-integration-tests --airflow-version 3.3.2

Waiting for Dag Runs
--------------------

The ``xcom`` commands can only run once their Dag run has finished, so the tests wait for it.
A freshly booted compose stack has to start the scheduler, queue the run and execute the tasks,
which on a slow machine can take longer than the default budget of 300 seconds:

.. code-block:: bash

   # Allow ten minutes for the Dag run to finish
   AIRFLOW_CTL_TEST_DAG_RUN_TIMEOUT=600 breeze testing airflow-ctl-integration-tests

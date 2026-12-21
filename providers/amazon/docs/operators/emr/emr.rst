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

==========
Amazon EMR
==========

`Amazon EMR <https://aws.amazon.com/emr/>`__ (previously called Amazon Elastic MapReduce)
is a managed cluster platform that simplifies running big data frameworks, such as Apache
Hadoop and Apache Spark, on AWS to process and analyze vast amounts of data. Using these
frameworks and related open-source projects, you can process data for analytics purposes
and business intelligence workloads.  Amazon EMR also lets you transform and move large
amounts of data into and out of other AWS data stores and databases, such as Amazon Simple
Storage Service (Amazon S3) and Amazon DynamoDB.

Prerequisite Tasks
------------------

.. include:: ../../_partials/prerequisite_tasks.rst

Generic Parameters
------------------

.. include:: ../../_partials/generic_parameters.rst

Operators
---------

.. note::
    In order to run the examples successfully, you need to create the IAM Service
    Roles(``EMR_EC2_DefaultRole`` and ``EMR_DefaultRole``) for Amazon EMR.  You can
    create these roles using the AWS CLI: ``aws emr create-default-roles``.

.. _howto/operator:EmrCreateJobFlowOperator:

Create an EMR job flow
======================

You can use :class:`~airflow.providers.amazon.aws.operators.emr.EmrCreateJobFlowOperator` to
create a new EMR job flow.  The cluster will be terminated automatically after finishing the steps.

The default behaviour is to mark the Dag Task node as success as soon as the cluster is launched
(``wait_policy=None``).
It is possible to modify this behaviour by using a different ``wait_policy``. Available options are:

- ``WaitPolicy.WAIT_FOR_COMPLETION`` - Dag Task node waits for the cluster to be running
- ``WaitPolicy.WAIT_FOR_STEPS_COMPLETION`` - Dag Task node waits for the cluster to terminate


This operator can be run in deferrable mode by passing ``deferrable=True`` as a parameter.
Using ``deferrable`` mode will release worker slots and leads to efficient utilization of
resources within Airflow cluster.However this mode will need the Airflow triggerer to be
available in your deployment.

JobFlow configuration
"""""""""""""""""""""

To create a job flow on EMR, you need to specify the configuration for the EMR cluster:

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr.py
    :language: python
    :start-after: [START howto_operator_emr_steps_config]
    :end-before: [END howto_operator_emr_steps_config]

Here we create an EMR single-node Cluster *PiCalc*. It only has a single step *calculate_pi* which
calculates the value of ``Pi`` using Spark.  The config ``'KeepJobFlowAliveWhenNoSteps': False``
tells the cluster to shut down after the step is finished.  Alternatively, a config without a ``Steps``
value can be used and Steps can be added at a later date using
:class:`~airflow.providers.amazon.aws.operators.emr.EmrAddStepsOperator`.  See details below.

.. note::
    EMR clusters launched with the EMR API like this one are not visible to all users by default, so
    you may not see the cluster in the EMR Management Console - you can change this by adding
    ``'VisibleToAllUsers': True`` at the end of the ``JOB_FLOW_OVERRIDES`` dict.

For more config information, please refer to `Boto3 EMR client <https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/emr.html#EMR.Client.run_job_flow>`__.

Create the Job Flow
"""""""""""""""""""

In the following code we are creating a new job flow using the configuration as explained above.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_emr_create_job_flow]
    :end-before: [END howto_operator_emr_create_job_flow]

.. _howto/operator:EmrAddStepsOperator:

Add Steps to an EMR job flow
============================

To add steps to an existing EMR Job flow you can use
:class:`~airflow.providers.amazon.aws.operators.emr.EmrAddStepsOperator`.
This operator can be run in deferrable mode by passing ``deferrable=True`` as a parameter.
Using ``deferrable`` mode will release worker slots and leads to efficient utilization of
resources within Airflow cluster.However this mode will need the Airflow triggerer to be
available in your deployment.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_emr_add_steps]
    :end-before: [END howto_operator_emr_add_steps]

OpenLineage parent job information
""""""""""""""""""""""""""""""""""

For Spark steps launched through ``command-runner.jar`` with ``spark-submit`` or ``run-example``,
:class:`~airflow.providers.amazon.aws.operators.emr.EmrAddStepsOperator` can inject OpenLineage parent job
information into the Spark arguments. This links OpenLineage events emitted by the Spark application to the
Airflow task that submitted the step.

Enable injection globally with the ``[openlineage] spark_inject_parent_job_info`` configuration option, or for
one operator by passing ``openlineage_inject_parent_job_info=True``. The operator preserves manually configured
``spark.openlineage.parent*`` properties and does not modify non-Spark steps. The Spark application must still
have the OpenLineage Spark integration installed and enabled.

See the `OpenLineage Spark automatic injection documentation
<https://airflow.apache.org/docs/apache-airflow-providers-openlineage/stable/spark.html#automatic-injection>`__
for configuration details and an example.

Durable execution
"""""""""""""""""

When ``wait_for_completion=True`` in synchronous mode, ``EmrAddStepsOperator`` is *durable* by default.
After adding the steps, it saves the cluster id and step ids to the
:doc:`task state store <apache-airflow:core-concepts/task-state-store>` before waiting for them. If the task
is retried, the operator checks the saved steps:

* if the saved steps belong to a different cluster than the one this try targets, for example because an
  upstream task created a new cluster, the operator adds the steps to the current cluster
* if any step failed, was cancelled or interrupted, is being cancelled, or the steps are no longer found, the
  operator adds the steps again, even if other saved steps are still running
* otherwise, if any step is still pending or running, the operator waits for the saved steps
  instead of adding them again
* if every step completed, the operator returns their ids without adding them again

With ``wait_for_completion=False``, the operator returns as soon as the steps are added. It saves nothing,
so a retry or clear adds the steps again.

Set ``durable=False`` to always add the steps again on retry. Durable execution requires Airflow 3.3 or newer
and does not apply to ``deferrable=True``.

The operator does not cancel steps when the task is killed, so after a worker crash, SIGTERM or
``execution_timeout`` the steps keep running and the retry waits for them.

Clearing a task can keep the saved ids. On Airflow 3.3 every clear keeps them. On 3.4 only clearing task
instances through the UI or REST API discards them. From Airflow 3.5 every clear discards them by default: tick
**Keep task state and resume** in the Clear dialog, send ``"keep_task_state": true``, or run
``airflow tasks clear --keep-task-state`` to keep them. When the ids are kept and every step already completed,
the cleared task returns without adding the steps again. See
:doc:`apache-airflow:core-concepts/resumable-tasks` for every way of clearing.

.. _howto/operator:EmrTerminateJobFlowOperator:

Terminate an EMR job flow
=========================

To terminate an EMR Job Flow you can use
:class:`~airflow.providers.amazon.aws.operators.emr.EmrTerminateJobFlowOperator`.
This operator can be run in deferrable mode by passing ``deferrable=True`` as a parameter.
Using ``deferrable`` mode will release worker slots and leads to efficient utilization of
resources within Airflow cluster.However this mode will need the Airflow triggerer to be
available in your deployment.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_emr_terminate_job_flow]
    :end-before: [END howto_operator_emr_terminate_job_flow]

.. _howto/operator:EmrModifyClusterOperator:

Modify Amazon EMR container
===========================

To modify an existing EMR container you can use
:class:`~airflow.providers.amazon.aws.sensors.emr.EmrContainerSensor`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_emr_modify_cluster]
    :end-before: [END howto_operator_emr_modify_cluster]

.. _howto/operator:EmrStartNotebookExecutionOperator:

Start an EMR notebook execution
====================================

You can use :class:`~airflow.providers.amazon.aws.operators.emr.EmrStartNotebookExecutionOperator` to
start a notebook execution on an existing notebook attached to a running cluster.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr_notebook_execution.py
   :language: python
   :dedent: 4
   :start-after: [START howto_operator_emr_start_notebook_execution]
   :end-before: [END howto_operator_emr_start_notebook_execution]

.. _howto/operator:EmrStopNotebookExecutionOperator:

Stop an EMR notebook execution
====================================

You can use :class:`~airflow.providers.amazon.aws.operators.emr.EmrStopNotebookExecutionOperator` to
stop a running notebook execution.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr_notebook_execution.py
   :language: python
   :dedent: 4
   :start-after: [START howto_operator_emr_stop_notebook_execution]
   :end-before: [END howto_operator_emr_stop_notebook_execution]

Sensors
-------

.. _howto/sensor:EmrNotebookExecutionSensor:

Wait on an EMR notebook execution state
=======================================

To monitor the state of an EMR notebook execution you can use
:class:`~airflow.providers.amazon.aws.sensors.emr.EmrNotebookExecutionSensor`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr_notebook_execution.py
   :language: python
   :dedent: 4
   :start-after: [START howto_sensor_emr_notebook_execution]
   :end-before: [END howto_sensor_emr_notebook_execution]

.. _howto/sensor:EmrJobFlowSensor:

Wait on an Amazon EMR job flow state
====================================

To monitor the state of an EMR job flow you can use
:class:`~airflow.providers.amazon.aws.sensors.emr.EmrJobFlowSensor`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr.py
    :language: python
    :dedent: 4
    :start-after: [START howto_sensor_emr_job_flow]
    :end-before: [END howto_sensor_emr_job_flow]

.. _howto/sensor:EmrStepSensor:

Wait on an Amazon EMR step state
================================

To monitor the state of an EMR job step you can use
:class:`~airflow.providers.amazon.aws.sensors.emr.EmrStepSensor`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_emr.py
    :language: python
    :dedent: 4
    :start-after: [START howto_sensor_emr_step]
    :end-before: [END howto_sensor_emr_step]

Throttling
----------

Amazon EMR has relatively low service quotas, which can be viewed in detail `here <https://docs.aws.amazon.com/general/latest/gr/emr.html#limits_emr>`__.
As a consequence, you might experience throttling issues when using any of the operators and sensors listed in this
page. To circumvent this limitation, consider customizing the AWS connection configuration to modify the default Boto3
retry strategy. `See AWS connection configuration documentation <https://airflow.apache.org/docs/apache-airflow-providers-amazon/stable/connections/aws.html#avoid-throttling-exceptions>`__.

Reference
---------

* `AWS boto3 library documentation for EMR <https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/emr.html>`__
* `AWS CLI - create-default-roles <https://docs.aws.amazon.com/cli/latest/reference/emr/create-default-roles.html>`__
* `Configure IAM Service Roles for Amazon EMR Permissions <https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-iam-roles.html>`__

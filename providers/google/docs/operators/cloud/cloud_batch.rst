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

Google Cloud Batch Operators
===============================

Cloud Batch is a fully managed batch service to schedule, queue, and execute batch jobs on Google's infrastructure.

For more information about the service visit `Google Cloud Batch documentation <https://cloud.google.com/batch>`__.

Prerequisite Tasks
^^^^^^^^^^^^^^^^^^

.. include:: /operators/_partials/prerequisite_tasks.rst

Submit a job
---------------------

Before you submit a job in Cloud Batch, you need to define it.
For more information about the Job object fields, visit `Google Cloud Batch Job description <https://cloud.google.com/python/docs/reference/batch/latest/google.cloud.batch_v1.types.Job>`__.

A simple job configuration can look as follows:

.. exampleinclude:: /../../google/tests/system/google/cloud/cloud_batch/example_cloud_batch.py
    :language: python
    :dedent: 0
    :start-after: [START howto_operator_batch_job_creation]
    :end-before: [END howto_operator_batch_job_creation]

With this configuration we can submit the job:
:class:`~airflow.providers.google.cloud.operators.cloud_batch.CloudBatchSubmitJobOperator`

.. exampleinclude:: /../../google/tests/system/google/cloud/cloud_batch/example_cloud_batch.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_batch_submit_job]
    :end-before: [END howto_operator_batch_submit_job]

or you can define the same operator in the deferrable mode:
:class:`~airflow.providers.google.cloud.operators.cloud_batch.CloudBatchSubmitJobOperator`

.. exampleinclude:: /../../google/tests/system/google/cloud/cloud_batch/example_cloud_batch.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_batch_submit_job_deferrable_mode]
    :end-before: [END howto_operator_batch_submit_job_deferrable_mode]

Note that this operator waits for the job complete its execution, and the Job's dictionary representation is pushed to XCom.

Durable execution
'''''''''''''''''

By default, in synchronous mode ``CloudBatchSubmitJobOperator`` is *durable*: the submitted job name is
persisted to :doc:`task state store <apache-airflow:core-concepts/task-state-store>` before polling begins.
If the task is retried, the operator checks the prior job's state:

* if it is ``QUEUED``, ``SCHEDULED`` or ``RUNNING``, the operator reconnects to it
* if it is ``SUCCEEDED``, the operator returns immediately without submitting again
* in any other state (failed, cancelled or cancelling, being deleted, unspecified or unknown) or if it is
  no longer found, the operator submits the job again

Cloud Batch keeps a finished job under its name until the job is deleted, so submitting again with the
same ``job_name`` fails with ``AlreadyExists`` while the prior job still exists, as it did before durable
execution.

Set ``durable=False`` to always submit on retry. Durable execution requires Airflow 3.3 or newer and does
not apply to ``deferrable=True``.

Clearing a task can keep the stored job name. On Airflow 3.3 every clear keeps it. On 3.4 only clearing
task instances through the UI or REST API discards it. From Airflow 3.5 every clear discards it by
default: tick **Keep task state and resume** in the Clear dialog, send ``"keep_task_state": true``, or
run ``airflow tasks clear --keep-task-state`` to keep it. When the name is kept and the job has already
``SUCCEEDED``, the cleared task returns without submitting again. See
:doc:`apache-airflow:core-concepts/resumable-tasks` for every way of clearing.

List a job's tasks
------------------

To list the tasks of a certain job, you can use:

:class:`~airflow.providers.google.cloud.operators.cloud_batch.CloudBatchListTasksOperator`

.. exampleinclude:: /../../google/tests/system/google/cloud/cloud_batch/example_cloud_batch.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_batch_list_tasks]
    :end-before: [END howto_operator_batch_list_tasks]

The operator takes two optional parameters: "limit" to limit the number of tasks returned, and "filter" to only list the tasks matching the `filter <https://cloud.google.com/sdk/gcloud/reference/topic/filters>`__.

List jobs
----------------------

To list the jobs, you can use:

:class:`~airflow.providers.google.cloud.operators.cloud_batch.CloudBatchListJobsOperator`

.. exampleinclude:: /../../google/tests/system/google/cloud/cloud_batch/example_cloud_batch.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_batch_list_jobs]
    :end-before: [END howto_operator_batch_list_jobs]

The operator takes two optional parameters: "limit" to limit the number of tasks returned, and "filter" to only list the tasks matching the `filter <https://cloud.google.com/sdk/gcloud/reference/topic/filters>`__.

Delete a job
-----------------

To delete a job you can use:

:class:`~airflow.providers.google.cloud.operators.cloud_batch.CloudBatchDeleteJobOperator`

.. exampleinclude:: /../../google/tests/system/google/cloud/cloud_batch/example_cloud_batch.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_delete_job]
    :end-before: [END howto_operator_delete_job]


Note that this operator waits for the job to be deleted, and the deleted Job's dictionary representation is pushed to XCom.

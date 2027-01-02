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

======================
AWS Glue Data Catalog
======================

The AWS Glue Data Catalog is a centralized metadata repository for data assets.
Use the operators below to manage Glue Data Catalog resources.

.. _howto/operator:GlueCatalogCreateDatabaseOperator:

Create a Catalog Database
~~~~~~~~~~~~~~~~~~~~~~~~~

To create a database in the AWS Glue Data Catalog, use
:class:`~airflow.providers.amazon.aws.operators.glue_catalog.GlueCatalogCreateDatabaseOperator`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_glue_catalog.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_glue_catalog_create_database]
    :end-before: [END howto_operator_glue_catalog_create_database]

Reference
~~~~~~~~~

* `AWS boto3 Library Documentation for Glue <https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/glue.html>`__

.. _howto/operator:GlueCatalogCreateTableOperator:

Create a Table
--------------

To create a table in an AWS Glue Data Catalog database, use
:class:`~airflow.providers.amazon.aws.operators.glue_catalog.GlueCatalogCreateTableOperator`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_glue_catalog.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_glue_catalog_create_table]
    :end-before: [END howto_operator_glue_catalog_create_table]

.. _howto/operator:GlueCatalogDeleteDatabaseOperator:

Delete a Catalog Database
~~~~~~~~~~~~~~~~~~~~~~~~~

To delete a database from the AWS Glue Data Catalog, use
:class:`~airflow.providers.amazon.aws.operators.glue_catalog.GlueCatalogDeleteDatabaseOperator`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_glue_catalog.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_glue_catalog_delete_database]
    :end-before: [END howto_operator_glue_catalog_delete_database]

.. _howto/operator:GlueCatalogDeleteTableOperator:

Delete a Table
--------------

To delete a table from an AWS Glue Data Catalog database, use
:class:`~airflow.providers.amazon.aws.operators.glue_catalog.GlueCatalogDeleteTableOperator`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_glue_catalog.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_glue_catalog_delete_table]
    :end-before: [END howto_operator_glue_catalog_delete_table]

.. _howto/operator:GlueCatalogCreatePartitionOperator:

Create a Partition
------------------

To create a partition in an AWS Glue Data Catalog table, use
:class:`~airflow.providers.amazon.aws.operators.glue_catalog.GlueCatalogCreatePartitionOperator`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_glue_catalog.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_glue_catalog_create_partition]
    :end-before: [END howto_operator_glue_catalog_create_partition]

.. _howto/operator:GlueCatalogBatchDeletePartitionOperator:

Batch Delete Partitions
-----------------------

To delete one or more partitions from an AWS Glue Data Catalog table, use
:class:`~airflow.providers.amazon.aws.operators.glue_catalog.GlueCatalogBatchDeletePartitionOperator`.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_glue_catalog.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_glue_catalog_batch_delete_partition]
    :end-before: [END howto_operator_glue_catalog_batch_delete_partition]

.. _howto/operator:GlueCatalogCreateTableOptimizerOperator:

Create an Iceberg table optimizer
---------------------------------

Use :class:`~airflow.providers.amazon.aws.operators.glue_catalog.GlueCatalogCreateTableOptimizerOperator`
to configure one optimizer on an existing Apache Iceberg table. Choose ``compaction``,
``retention``, or ``orphan_file_deletion`` and pass the corresponding Glue
``TableOptimizerConfiguration`` dictionary. The task returns ``None`` after configuration.
Glue decides when to run the optimizer.

The Airflow AWS identity needs ``glue:CreateTableOptimizer`` and ``iam:PassRole`` for the
optimizer role. Grant the role access to the table and its data as described in the
`AWS Glue optimization prerequisites <https://docs.aws.amazon.com/glue/latest/dg/optimization-prerequisites.html>`__.

This example enables compaction. If Glue accepted a request but the response was lost, a retry
can return ``AlreadyExistsException``. With the default ``if_exists="skip"``, the task succeeds
without comparing or updating the existing settings. Use ``if_exists="fail"`` to propagate the
conflict, even if an earlier attempt created the optimizer.

.. warning::

    With ``if_exists="skip"``, an existing retention or orphan file deletion optimizer
    can continue deleting data under its current settings even if the task requests
    ``enabled=False`` or a longer retention period.

A successful task does not guarantee that a later optimization run will succeed. Use Glue
``GetTableOptimizer`` to inspect the latest run or ``ListTableOptimizerRuns`` for the run history.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_glue_table_optimizer.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_glue_create_table_optimizer]
    :end-before: [END howto_operator_glue_create_table_optimizer]

.. _howto/operator:GlueCatalogUpdateTableOptimizerOperator:

Update an Iceberg table optimizer
---------------------------------

Use :class:`~airflow.providers.amazon.aws.operators.glue_catalog.GlueCatalogUpdateTableOptimizerOperator`
to change the configuration of an existing optimizer. For example, you can pause compaction
during a bulk load by setting ``enabled`` to ``False``.

.. exampleinclude:: /../../amazon/tests/system/amazon/aws/example_glue_table_optimizer.py
    :language: python
    :dedent: 4
    :start-after: [START howto_operator_glue_update_table_optimizer]
    :end-before: [END howto_operator_glue_update_table_optimizer]

The operator passes ``table_optimizer_configuration`` directly to Glue. To check the resulting
settings, use ``GetTableOptimizer``. The task returns ``None`` when Glue accepts the update
and fails with ``EntityNotFoundException`` if the optimizer does not exist.

The Airflow AWS identity needs ``glue:UpdateTableOptimizer`` and ``iam:PassRole`` for the
optimizer role.

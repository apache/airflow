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

Google Managed Service for Apache Spark Operators
=================================================

Managed Service for Apache Spark is a managed Apache Spark and Apache Hadoop service that lets you
take advantage of open source data tools for batch processing, querying, streaming and machine learning.
Managed Spark automation helps you create clusters quickly, manage them easily, and
save money by turning clusters off when you don't need them.

For more information about the service visit `Managed Spark production documentation <Product documentation <https://cloud.google.com/dataproc/docs/reference>`__

Prerequisite Tasks
------------------

.. include:: /operators/_partials/prerequisite_tasks.rst


Sovereign Cloud from Google guidance
------------------------------------

Sovereign Cloud from Google is a Google Cloud deployment with a separate service endpoint surface from
standard Google Cloud regions. Dataproc support in Sovereign Cloud from Google can therefore differ from
Dataproc support in standard Google Cloud. If a Dataproc API method or job type is not implemented in
Sovereign Cloud from Google, the corresponding Airflow operator or job configuration will not run there.
This is a Dataproc service availability limitation, not a Cloud Composer or Airflow operator limitation.

The following Dataproc job configurations were available in the tested Sovereign Cloud from Google environment:

* Hadoop jobs.
* Hive jobs.
* PySpark jobs.
* Spark jobs.
* Spark SQL jobs.
* Trino jobs.

The following Dataproc job configurations were not available in the tested environment:

* ``PigJob``.
* ``PrestoJob``.
* ``SparkRJob``.
* ``FlinkJob``.

The following operators do not work in Sovereign Cloud from Google because the corresponding Dataproc API
methods are not implemented there yet:

* Workflow template operators:
  :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocCreateWorkflowTemplateOperator`,
  :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocInstantiateWorkflowTemplateOperator`, and
  :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocInstantiateInlineWorkflowTemplateOperator`.
* Batch operators:
  :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocCreateBatchOperator`,
  :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocGetBatchOperator`,
  :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocListBatchesOperator`,
  :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocDeleteBatchOperator`, and
  :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocCancelOperationOperator`.

The same limitation was observed with ``gcloud`` commands, so this is not a Cloud Composer or Airflow
operator limitation.

When running in Sovereign Cloud from Google, verify that the Dataproc API method and job type are available
in that environment before relying on the corresponding Airflow operator in a production DAG.


.. _howto/operator:DataprocCreateClusterOperator:
.. _howto/operator:DataprocInstantiateInlineWorkflowTemplateOperator:

Create a Cluster
----------------

When you create a Managed Spark cluster, you have the option to choose Compute Engine as the deployment platform.
In this configuration, Managed Spark automatically provisions the required Compute Engine VM instances to run the cluster.
The VM instances are used for the main node, primary worker and secondary worker nodes (if specified).
These VM instances are created and managed by Compute Engine, while Managed Spark takes care of configuring the software and
orchestration required for the big data processing tasks.
By providing the configuration for your nodes, you describe the configuration of primary and
secondary nodes, and status of a cluster of Compute Engine instances.
Configuring secondary worker nodes, you can specify the number of workers and their types. By
enabling the Preemptible option to use Preemptible VMs (equivalent to Spot instances) for those nodes, you
can take advantage of the cost savings provided by these instances for your Managed Spark workloads.
The primary node, which typically hosts the cluster main and various control services, does not have the Preemptible
option because it's crucial for the primary node to maintain stability and availability.
Once a cluster is created, the configuration settings, including the preemptibility of secondary worker nodes,
cannot be modified directly.

For more information about the available fields to pass when creating a cluster, visit `Managed Spark create cluster API. <https://cloud.google.com/dataproc/docs/reference/rest/v1/projects.regions.clusters#Cluster>`__

A cluster configuration can look as followed:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_hive.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_create_cluster]
    :end-before: [END how_to_cloud_dataproc_create_cluster]

With this configuration we can create the cluster:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocCreateClusterOperator`

The executable example below still imports the compatibility name
``DataprocCreateClusterOperator``. The preferred alias for new code is
``ManagedSparkCreateClusterOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_hive.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_cluster_operator]
    :end-before: [END how_to_cloud_dataproc_create_cluster_operator]

Managed Spark on GKE deploys Managed Spark virtual clusters on a GKE cluster. Unlike Managed Spark on Compute Engine clusters,
Managed Spark on GKE virtual clusters do not include separate main and worker VMs. Instead, when you create a Managed Spark on
GKE virtual cluster, Managed Spark on GKE creates node pools within a GKE cluster. Managed Spark on GKE jobs are run as pods on
these node pools. The node pools and scheduling of pods on the node pools are managed by GKE.

When creating a GKE Managed Spark cluster, you can specify the usage of Preemptible VMs for the underlying compute resources.
GKE supports the use of Preemptible VMs as a cost-saving measure.
By enabling Preemptible VMs, GKE will provision the cluster nodes using Preemptible VMs. Or you can create nodes as
Spot VM instances, which are the latest update to legacy preemptible VMs.
This can be beneficial for running Managed Spark workloads on GKE while optimizing costs.

To create Managed Spark cluster in Google Kubernetes Engine you could pass cluster configuration:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_gke.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_create_cluster_in_gke_config]
    :end-before: [END how_to_cloud_dataproc_create_cluster_in_gke_config]

With this configuration we can create the cluster:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocCreateClusterOperator`

The executable example below still imports the compatibility name
``DataprocCreateClusterOperator``. The preferred alias for new code is
``ManagedSparkCreateClusterOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_gke.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_cluster_operator_in_gke]
    :end-before: [END how_to_cloud_dataproc_create_cluster_operator_in_gke]

You can also create Managed Spark cluster with optional component Presto.
To do so, please use the following configuration.
Note that default image might not support the chosen optional component.
If this is your case, please specify correct ``image_version`` that you can find in the
`documentation.  <https://cloud.google.com/dataproc/docs/concepts/components/overview#available_optional_components>`__

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_presto.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_create_cluster]
    :end-before: [END how_to_cloud_dataproc_create_cluster]

You can also create Managed Spark cluster with optional component Trino.
To do so, please use the following configuration.
Note that default image might not support the chosen optional component.
If this is your case, please specify correct ``image_version`` that you can find in the
`documentation.  <https://cloud.google.com/dataproc/docs/concepts/components/overview#available_optional_components>`__


.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_trino.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_create_cluster]
    :end-before: [END how_to_cloud_dataproc_create_cluster]

You can use deferrable mode for this action in order to run the operator asynchronously:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_deferrable.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_cluster_operator_async]
    :end-before: [END how_to_cloud_dataproc_create_cluster_operator_async]

High Obtainability (HO) mode clusters
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

High Obtainability (HO) mode enables creating Dataproc clusters using abstract hardware requirements
(number of instances, core count, and hardware class) instead of concrete machine types. The Dataproc backend
resolves these requirements into a ranked list of widely available machine families to minimize stockouts and
improve cluster creation reliability. For more information, refer to the
`Dataproc High Obtainability documentation <https://docs.cloud.google.com/managed-spark/docs/concepts/configuring-clusters/high-obtainability>`_
and the `FlexibleInstanceGroupConfig API reference <https://cloud.google.com/dataproc/docs/reference/rest/v1/ClusterConfig#FlexibleInstanceGroupConfig>`_.

High Obtainability clusters have the following characteristics:

* **Mandatory AutoZone**: HO clusters require AutoZone to dynamically select an optimal zone; do not specify a ``zone``.
* **Cluster-wide flexible config**: Primary node (``master_flexible_config``) and primary workers (``worker_flexible_config``) must both use flexible configurations (or omit
  ``worker_flexible_config`` and set ``dataproc:dataproc.allow.zero.workers`` to ``"true"`` in
  ``software_config.properties`` for a single-node cluster).
* **Mutual exclusivity**: Concrete node group configurations (``master_config``,
  ``worker_config``, ``secondary_worker_config``) cannot be mixed with flexible configs.
* **Secondary workers**: In HO mode, secondary workers are configured via ``secondary_worker_flexible_config``.
* **Allowed core counts**: Supported core counts per instance are 2, 4, 8, 16, and 32.
* **Hardware classes**: Supported hardware classes are ``STANDARD`` and ``PERFORMANCE``.

A High Obtainability cluster configuration can be defined directly as a dictionary:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_high_obtainability.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_create_ho_cluster_config]
    :end-before: [END how_to_cloud_dataproc_create_ho_cluster_config]

And created with :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocCreateClusterOperator`:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_high_obtainability.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_ho_cluster_operator]
    :end-before: [END how_to_cloud_dataproc_create_ho_cluster_operator]

Multi-zone clusters
^^^^^^^^^^^^^^^^^^^

Multi-zone clusters can create instances across multiple Compute Engine zones within a region to improve
resource availability and reduce stockouts. To configure a multi-zone cluster, set ``multi_zone_config`` under
``gce_cluster_config`` (for example, ``{"target_shape": "ANY"}`` or a native
``google.cloud.dataproc_v1.types.MultiZoneConfig`` instance) and omit ``zone_uri``. For more information, refer to the
`MultiZoneConfig Python reference <https://cloud.google.com/python/docs/reference/dataproc/latest/google.cloud.dataproc_v1.types.MultiZoneConfig>`__
and the `GceClusterConfig REST API reference <https://cloud.google.com/dataproc/docs/reference/rest/v1/ClusterConfig#GceClusterConfig>`__.

A multi-zone cluster configuration can look as follows:

.. code-block:: python

    CLUSTER_CONFIG = {
        "gce_cluster_config": {
            "multi_zone_config": {
                "target_shape": "ANY",
            },
        },
        "master_config": {
            "num_instances": 1,
            "machine_type_uri": "n1-standard-4",
            "disk_config": {"boot_disk_type": "pd-standard", "boot_disk_size_gb": 32},
        },
        "worker_config": {
            "num_instances": 2,
            "machine_type_uri": "n1-standard-4",
            "disk_config": {"boot_disk_type": "pd-standard", "boot_disk_size_gb": 32},
        },
    }

Generating Cluster Config
^^^^^^^^^^^^^^^^^^^^^^^^^

.. warning::
    **Deprecated:** The :class:`~airflow.providers.google.cloud.operators.dataproc.ClusterGenerator`
    class is deprecated and will be removed after September 1, 2027. Please pass
    ``cluster_config`` or ``virtual_cluster_config`` dictionaries directly as arguments to the
    ``DataprocCreateClusterOperator``.

Diagnose a cluster
------------------
Managed Spark supports the collection of `cluster diagnostic information <https://cloud.google.com/dataproc/docs/support/diagnose-cluster-command#diagnostic_summary_and_archive_contents>`_
like system, Spark, Hadoop, and Managed Spark logs, cluster configuration files that can be used to troubleshoot a Managed Spark cluster or job.
It is important to note that this information can only be collected before the cluster is deleted.
For more information about the available fields to pass when diagnosing a cluster, visit
`Managed Spark diagnose cluster API. <https://cloud.google.com/dataproc/docs/reference/rest/v1/projects.regions.clusters/diagnose>`_

To diagnose a Managed Spark cluster use:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocDiagnoseClusterOperator`.

The executable example below still imports the compatibility name
``DataprocDiagnoseClusterOperator``. The preferred alias for new code is
``ManagedSparkDiagnoseClusterOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_diagnose.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_diagnose_cluster]
    :end-before: [END how_to_cloud_dataproc_diagnose_cluster]

You can also use deferrable mode in order to run the operator asynchronously:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_diagnose.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_diagnose_cluster_deferrable]
    :end-before: [END how_to_cloud_dataproc_diagnose_cluster_deferrable]

Update a cluster
----------------
You can scale the cluster up or down by providing a cluster config and a updateMask.
In the updateMask argument you specifies the path, relative to Cluster, of the field to update.
For more information on updateMask and other parameters take a look at `Managed Spark update cluster API. <https://cloud.google.com/dataproc/docs/reference/rest/v1/projects.regions.clusters/patch>`__

An example of a new cluster config and the updateMask:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_update.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_updatemask_cluster_operator]
    :end-before: [END how_to_cloud_dataproc_updatemask_cluster_operator]

To update a cluster you can use:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocUpdateClusterOperator`

The executable example below still imports the compatibility name
``DataprocUpdateClusterOperator``. The preferred alias for new code is
``ManagedSparkUpdateClusterOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_update.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_update_cluster_operator]
    :end-before: [END how_to_cloud_dataproc_update_cluster_operator]

You can use deferrable mode for this action in order to run the operator asynchronously:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_deferrable.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_update_cluster_operator_async]
    :end-before: [END how_to_cloud_dataproc_update_cluster_operator_async]

Scaling High Obtainability (HO) clusters
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

For clusters created in High Obtainability mode, scale through the flexible update paths:
``config.worker_flexible_config.num_instances`` and ``config.secondary_worker_flexible_config.num_instances``
using :class:`~airflow.providers.google.cloud.operators.dataproc.DataprocUpdateClusterOperator`:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_high_obtainability.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_scale_ho_cluster]
    :end-before: [END how_to_cloud_dataproc_scale_ho_cluster]

Starting a cluster
---------------------------

To start a cluster you can use the
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocStartClusterOperator`:

The executable example below still imports the compatibility name
``DataprocStartClusterOperator``. The preferred alias for new code is
``ManagedSparkStartClusterOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_start_stop.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_start_cluster_operator]
    :end-before: [END how_to_cloud_dataproc_start_cluster_operator]

Stopping a cluster
---------------------------

To stop a cluster you can use the
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocStopClusterOperator`:

The executable example below still imports the compatibility name
``DataprocStopClusterOperator``. The preferred alias for new code is
``ManagedSparkStopClusterOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_start_stop.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_stop_cluster_operator]
    :end-before: [END how_to_cloud_dataproc_stop_cluster_operator]

Deleting a cluster
------------------

To delete a cluster you can use:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocDeleteClusterOperator`.

The executable example below still imports the compatibility name
``DataprocDeleteClusterOperator``. The preferred alias for new code is
``ManagedSparkDeleteClusterOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_hive.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_delete_cluster_operator]
    :end-before: [END how_to_cloud_dataproc_delete_cluster_operator]

You can use deferrable mode for this action in order to run the operator asynchronously:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_cluster_deferrable.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_delete_cluster_operator_async]
    :end-before: [END how_to_cloud_dataproc_delete_cluster_operator_async]

Submit a job to a cluster
-------------------------

Managed Spark supports submitting jobs of different big data components.
The list currently includes Spark, PySpark, Hadoop, Trino, Pig, Flink and Hive.
For more information on versions and images take a look at `Cloud Managed Spark Image version list <https://cloud.google.com/dataproc/docs/concepts/versioning/dataproc-versions>`__

To submit a job to the cluster you need to provide a job source file. The job source file can be on GCS, the cluster or on your local
file system. You can specify a file:/// path to refer to a local file on a cluster's primary node.

The job configuration can be submitted by using:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocSubmitJobOperator`.

The executable example below still imports the compatibility name
``DataprocSubmitJobOperator``. The preferred alias for new code is
``ManagedSparkSubmitJobOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_pyspark.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_submit_job_to_cluster_operator]
    :end-before: [END how_to_cloud_dataproc_submit_job_to_cluster_operator]

Examples of job configurations to submit
----------------------------------------

We have provided an example for every framework below.
There are more arguments to provide in the jobs than the examples show. For the complete list of arguments take a look at
`DataProc Job arguments <https://cloud.google.com/dataproc/docs/reference/rest/v1/projects.regions.jobs>`__

Example of the configuration for a PySpark Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_pyspark.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_pyspark_config]
    :end-before: [END how_to_cloud_dataproc_pyspark_config]

Example of the configuration for a SparkSQl Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_spark_sql.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_sparksql_config]
    :end-before: [END how_to_cloud_dataproc_sparksql_config]

Example of the configuration for a Spark Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_spark.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_spark_config]
    :end-before: [END how_to_cloud_dataproc_spark_config]

Example of the configuration for a Spark Job running in `deferrable mode <https://airflow.apache.org/docs/apache-airflow/stable/concepts/deferring.html>`__:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_spark_deferrable.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_spark_deferrable_config]
    :end-before: [END how_to_cloud_dataproc_spark_deferrable_config]

Example of the configuration for a Hive Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_hive.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_hive_config]
    :end-before: [END how_to_cloud_dataproc_hive_config]

Example of the configuration for a Hadoop Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_hadoop.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_hadoop_config]
    :end-before: [END how_to_cloud_dataproc_hadoop_config]

Example of the configuration for a Pig Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_pig.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_pig_config]
    :end-before: [END how_to_cloud_dataproc_pig_config]

Example of the configuration for a SparkR Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_sparkr.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_sparkr_config]
    :end-before: [END how_to_cloud_dataproc_sparkr_config]

Example of the configuration for a Presto Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_presto.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_presto_config]
    :end-before: [END how_to_cloud_dataproc_presto_config]

Example of the configuration for a Trino Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_trino.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_trino_config]
    :end-before: [END how_to_cloud_dataproc_trino_config]

Example of the configuration for a Flink Job:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_flink.py
    :language: python
    :dedent: 0
    :start-after: [START how_to_cloud_dataproc_flink_config]
    :end-before: [END how_to_cloud_dataproc_flink_config]

Working with workflows templates
--------------------------------

Managed Spark supports creating workflow templates that can be triggered later on.

A workflow template can be created using:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocCreateWorkflowTemplateOperator`.

The executable example below still imports the compatibility name
``DataprocCreateWorkflowTemplateOperator``. The preferred alias for new code is
``ManagedSparkCreateWorkflowTemplateOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_workflow.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_workflow_template]
    :end-before: [END how_to_cloud_dataproc_create_workflow_template]

Once a workflow is created users can trigger it using
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocInstantiateWorkflowTemplateOperator`:

The executable example below still imports the compatibility name
``DataprocInstantiateWorkflowTemplateOperator``. The preferred alias for new code is
``ManagedSparkInstantiateWorkflowTemplateOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_workflow.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_trigger_workflow_template]
    :end-before: [END how_to_cloud_dataproc_trigger_workflow_template]

Also for all this action you can use operator in the deferrable mode:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_workflow_deferrable.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_trigger_workflow_template_async]
    :end-before: [END how_to_cloud_dataproc_trigger_workflow_template_async]

The inline operator is an alternative. It creates a workflow, run it, and delete it afterwards:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocInstantiateInlineWorkflowTemplateOperator`:

The executable example below still imports the compatibility name
``DataprocInstantiateInlineWorkflowTemplateOperator``. The preferred alias for new code is
``ManagedSparkInstantiateInlineWorkflowTemplateOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_workflow.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_instantiate_inline_workflow_template]
    :end-before: [END how_to_cloud_dataproc_instantiate_inline_workflow_template]

Also for all this action you can use operator in the deferrable mode:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_workflow_deferrable.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_instantiate_inline_workflow_template_async]
    :end-before: [END how_to_cloud_dataproc_instantiate_inline_workflow_template_async]


Create a Batch
--------------

Managed Spark supports creating a batch workload.

A batch can be created using:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocCreateBatchOperator`.

The executable example below still imports the compatibility name
``DataprocCreateBatchOperator``. The preferred alias for new code is
``ManagedSparkCreateBatchOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_batch_operator]
    :end-before: [END how_to_cloud_dataproc_create_batch_operator]

When you need a readable ID and retry-safe uniqueness, set ``batch_id_prefix`` instead of ``batch_id``.
The operator generates a new ``<batch_id_prefix>-<8 hex characters>`` ID each time it creates a batch.
In durable mode (below) a retry may reconnect to the previous attempt's batch instead of creating one.
``batch_id_prefix`` cannot be combined with ``request_id``, because Dataproc returns the original
operation for a repeated ``request_id``.
The prefix is used as-is (no normalization), and Dataproc validates the resulting batch ID.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_batch_operator_with_prefix]
    :end-before: [END how_to_cloud_dataproc_create_batch_operator_with_prefix]

By default the operator is *durable* in synchronous mode: the created batch id is persisted to task state
before waiting begins. On retry the operator checks the stored batch:

* if it is still pending or running, the operator reconnects and keeps waiting
* if it already succeeded, the operator returns its result without creating a new batch
* if it failed, was cancelled or no longer exists, the operator creates a new batch. When you set
  ``batch_id``, the operator tries that ID first. If it is taken, for example by the failed batch, the new
  batch gets a ``<batch_id>-<8 hex characters>`` ID, because Dataproc does not allow reusing a batch ID.
  Downstream tasks should read the batch ID from this task's XCom (``['name'].split('/') | last``)
  rather than repeat ``batch_id``.

Durable execution requires Airflow 3.3 or newer and is a no-op on earlier versions. Set ``durable=False``
to always create a new batch on retry. It does not apply to ``asynchronous=True`` or ``deferrable=True``.

Reconnecting helps when the worker dies without a chance to clean up, such as an OOM kill or a lost
node. On SIGTERM or ``execution_timeout``, ``on_kill`` cancels the batch the attempt is waiting on,
whether the attempt created it or reconnected to it, so the retry creates a new batch.

Clearing a task can keep the stored batch id. On Airflow 3.3 every clear keeps it. On 3.4 only
clearing task instances through the UI or REST API discards it. From Airflow 3.5 every clear discards
it by default: tick **Keep task state and resume** in the Clear dialog, send ``"keep_task_state": true``,
or run ``airflow tasks clear --keep-task-state`` to keep it. When the id is kept and the batch already
succeeded, the cleared task returns without creating a new batch. See
:doc:`apache-airflow:core-concepts/resumable-tasks` for every way of clearing.

For creating a batch with Persistent History Server first you should create a Managed Spark Cluster
with specific parameters. Documentation how create cluster you can find
`here <https://cloud.google.com/dataproc/docs/concepts/jobs/history-server#setting_up_a_persistent_history_server>`__:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch_persistent.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_cluster_for_persistent_history_server]
    :end-before: [END how_to_cloud_dataproc_create_cluster_for_persistent_history_server]

After Cluster was created you should add it to the Batch configuration.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch_persistent.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_batch_operator_with_persistent_history_server]
    :end-before: [END how_to_cloud_dataproc_create_batch_operator_with_persistent_history_server]

To check if operation succeeded you can use
:class:`~airflow.providers.google.cloud.sensors.dataproc.DataprocBatchSensor`.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_batch_async_sensor]
    :end-before: [END how_to_cloud_dataproc_batch_async_sensor]

Also for all this action you can use operator in the deferrable mode:

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch_deferrable.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_create_batch_operator_async]
    :end-before: [END how_to_cloud_dataproc_create_batch_operator_async]

Get a Batch
-----------

To get a batch you can use:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocGetBatchOperator`.

The executable example below still imports the compatibility name
``DataprocGetBatchOperator``. The preferred alias for new code is
``ManagedSparkGetBatchOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_get_batch_operator]
    :end-before: [END how_to_cloud_dataproc_get_batch_operator]

List a Batch
------------

To get a list of exists batches you can use:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocListBatchesOperator`.

The executable example below still imports the compatibility name
``DataprocListBatchesOperator``. The preferred alias for new code is
``ManagedSparkListBatchesOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_list_batches_operator]
    :end-before: [END how_to_cloud_dataproc_list_batches_operator]

Delete a Batch
--------------

To delete a batch you can use:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocDeleteBatchOperator`.

The executable example below still imports the compatibility name
``DataprocDeleteBatchOperator``. The preferred alias for new code is
``ManagedSparkDeleteBatchOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_delete_batch_operator]
    :end-before: [END how_to_cloud_dataproc_delete_batch_operator]

Cancel a Batch Operation
------------------------

To cancel an operation you can use:
:class:`~airflow.providers.google.cloud.operators.dataproc.DataprocCancelOperationOperator`.

The executable example below still imports the compatibility name
``DataprocCancelOperationOperator``. The preferred alias for new code is
``ManagedSparkCancelOperationOperator``.

.. exampleinclude:: /../../google/tests/system/google/cloud/dataproc/example_dataproc_batch.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_dataproc_cancel_operation_operator]
    :end-before: [END how_to_cloud_dataproc_cancel_operation_operator]

References
^^^^^^^^^^
For further information, take a look at:

* `DataProc API documentation <https://cloud.google.com/dataproc/docs/reference>`__
* `Product documentation <https://cloud.google.com/dataproc/docs/reference>`__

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




Define an operator extra link
=============================

If you want to add extra links to operators you can define them via a plugin or provider package.
Extra links will be displayed in task details page in Grid view.

.. image:: ../img/operator_extra_link.png

The following code shows how to add extra links to an operator via Plugins:

.. code-block:: python

    from airflow.sdk import BaseOperator
    from airflow.sdk import BaseOperatorLink
    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.plugins_manager import AirflowPlugin


    class GoogleLink(BaseOperatorLink):
        name = "Google"

        def get_link(self, operator: BaseOperator, *, ti_key: TaskInstanceKey):
            return "https://www.google.com"


    class MyFirstOperator(BaseOperator):
        operator_extra_links = (GoogleLink(),)

        def __init__(self, **kwargs):
            super().__init__(**kwargs)

        def execute(self, context):
            self.log.info("Hello World!")


    # Defining the plugin class
    class AirflowExtraLinkPlugin(AirflowPlugin):
        name = "extra_link_plugin"
        operator_extra_links = [
            GoogleLink(),
        ]

The extra links defined via custom Airflow Provider or Airflow operators will be pushed as an xcom to the XCom table in
metadata DB during task execution. During display in the grid view, this xcom is retrieved and displayed.

You can also add a global operator extra link that will be available to
all the operators through an Airflow plugin or through Airflow providers. You can learn more about it in the
:ref:`plugin interface <plugins-interface>` and in :doc:`apache-airflow-providers:index`.

You can see all the extra links available via community-managed providers in
:doc:`apache-airflow-providers:core-extensions/extra-links`.


Add or override Links to Existing Operators
-------------------------------------------

You can also add (or override) an extra link to existing operators
through an Airflow plugin or custom provider.

For example, the following Airflow plugin will add an Operator Link on all
tasks using :class:`~airflow.providers.amazon.aws.transfers.gcs_to_s3.GCSToS3Operator` operator.

**Adding Operator Links to Existing Operators**
``plugins/extra_link.py``:

.. code-block:: python

  from airflow.sdk import BaseOperator, BaseOperatorLink
  from airflow.models.taskinstancekey import TaskInstanceKey
  from airflow.plugins_manager import AirflowPlugin
  from airflow.providers.amazon.aws.transfers.gcs_to_s3 import GCSToS3Operator


  class S3LogLink(BaseOperatorLink):
      name = "S3"

      # Add list of all the operators to which you want to add this extra link
      # Example: operators = [GCSToS3Operator, GCSToBigQueryOperator]
      operators = [GCSToS3Operator]

      def get_link(self, operator: BaseOperator, *, ti_key: TaskInstanceKey):
          # Invalid bucket name because upper case letters and underscores are used
          # This will not be a valid bucket in any region
          bucket_name = "Invalid_Bucket_Name"
          return "https://s3.amazonaws.com/airflow-logs/{bucket_name}/{dag_id}/{task_id}/{run_id}".format(
              bucket_name=bucket_name,
              dag_id=operator.dag_id,
              task_id=operator.task_id,
              run_id=ti_key.run_id,
          )


  # Defining the plugin class
  class AirflowExtraLinkPlugin(AirflowPlugin):
      name = "extra_link_plugin"
      operator_extra_links = [
          S3LogLink(),
      ]



**Overriding Operator Links of Existing Operators**:

It is also possible to replace a built-in link on an operator via a Plugin. For example
:class:`~airflow.providers.google.cloud.operators.bigquery.BigQueryInsertJobOperator` includes a link to the Google Cloud
Console, but if we wanted to change that link we could do:

.. code-block:: python

    from airflow.sdk import BaseOperator, BaseOperatorLink
    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.plugins_manager import AirflowPlugin
    from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

    # Change from https to http just to display the override
    BIGQUERY_JOB_DETAILS_LINK_FMT = "http://console.cloud.google.com/bigquery?j={job_id}"


    class BigQueryDatasetLink(BaseGoogleLink):
        """
        Helper class for constructing BigQuery Dataset Link.
        """

        name = "BigQuery Dataset"
        key = "bigquery_dataset"
        format_str = BIGQUERY_DATASET_LINK_FMT

        @staticmethod
        def persist(
            context: Context,
            task_instance: BaseOperator,
            dataset_id: str,
            project_id: str,
        ):
            task_instance.xcom_push(
                context,
                key=BigQueryDatasetLink.key,
                value={"dataset_id": dataset_id, "project_id": project_id},
            )


    # Defining the plugin class
    class AirflowExtraLinkPlugin(AirflowPlugin):
        name = "extra_link_plugin"
        operator_extra_links = [
            BigQueryDatasetLink(),
        ]


**Adding Operator Links via Providers**

As explained in :doc:`apache-airflow-providers:index`, when you create your own Airflow Provider, you can
specify the list of operators that provide extra link capability. This happens by including the operator
class name in the ``provider-info`` information stored in your Provider's package meta-data:

Example meta-data required in your provider-info dictionary (this is part of the meta-data returned
by ``apache-airflow-providers-google`` provider currently):

.. code-block:: yaml

    extra-links:
      - airflow.providers.google.cloud.links.bigquery.BigQueryDatasetLink
      - airflow.providers.google.cloud.links.bigquery.BigQueryTableLink

You can include as many operators with extra links as you want.

Read XComs in a plugin extra link
---------------------------------

The links an operator lists in its own ``operator_extra_links`` are resolved in the task process when the task
finishes. The links a plugin registers are resolved in the API server instead, each time the UI requests them.
The Task SDK class ``airflow.sdk.execution_time.xcom.XCom`` only works in a task process, so calling
``XCom.get_value`` in the ``get_link`` method of a plugin link fails. Read the XCom with ``XComModel`` instead.

For example, this plugin adds a link to the URL that a task pushed to XCom with the key ``report_url``:

.. code-block:: python

    from airflow.models.taskinstancekey import TaskInstanceKey
    from airflow.models.xcom import XComModel
    from airflow.plugins_manager import AirflowPlugin
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.sdk import BaseOperator, BaseOperatorLink
    from airflow.utils.session import create_session


    class ReportLink(BaseOperatorLink):
        name = "Report"
        operators = [PythonOperator]

        def get_link(self, operator: BaseOperator, *, ti_key: TaskInstanceKey) -> str:
            with create_session() as session:
                xcom = session.scalars(
                    XComModel.get_many(
                        key="report_url",
                        dag_ids=ti_key.dag_id,
                        run_id=ti_key.run_id,
                        task_ids=ti_key.task_id,
                        map_indexes=ti_key.map_index,
                        try_number=ti_key.try_number,
                        limit=1,
                    )
                ).first()
                # The API server must not import or instantiate the classes named in an XCom value.
                return XComModel.deserialize_value_primitives(xcom) if xcom else ""


    class AirflowExtraLinkPlugin(AirflowPlugin):
        name = "extra_link_plugin"
        operator_extra_links = [
            ReportLink(),
        ]

If you use a custom XCom backend, this returns the value as it is stored in the metadata database, which can be a
reference to the real value. ``XComModel`` is not part of the :doc:`public interface </public-airflow-interface>`,
so test such links when you upgrade Airflow.

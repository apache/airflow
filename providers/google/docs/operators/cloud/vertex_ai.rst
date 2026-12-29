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

Google Cloud VertexAI Operators
=======================================

The `Google Cloud VertexAI <https://cloud.google.com/vertex-ai/docs>`__
brings AutoML and AI Platform together into a unified API, client library, and user
interface. AutoML lets you train models on image, tabular, and text datasets
without writing code, while training in AI Platform lets you run custom training code.
With Vertex AI, both AutoML training and custom training are available options.
Whichever option you choose for training, you can save models, deploy models, and
request predictions with Vertex AI.

Managing Agent Engines
^^^^^^^^^^^^^^^^^^^^^^

The operators below manage `Vertex AI Agent Engine
<https://docs.cloud.google.com/vertex-ai/generative-ai/docs/agent-engine/overview>`__ resources.

To create a Vertex AI Agent Engine you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.agent_engine.CreateAgentEngineOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_agent_engine.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_agent_engine_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_agent_engine_operator]

To get an Agent Engine you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.agent_engine.GetAgentEngineOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_agent_engine.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_get_agent_engine_operator]
    :end-before: [END how_to_cloud_vertex_ai_get_agent_engine_operator]

To query a Reasoning Engine synchronously you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.agent_engine.RunReasoningEngineQueryOperator`.
The operator calls the public ``query_reasoning_engine`` GAPIC method and returns
the serialized response without using Google Cloud Storage.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_agent_engine.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_run_reasoning_engine_query_operator]
    :end-before: [END how_to_cloud_vertex_ai_run_reasoning_engine_query_operator]

To run a query job on an Agent Engine you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.agent_engine.RunQueryJobOperator`.
The operator uses the public ``run_query_job`` SDK method. The ``config`` parameter
can include ``query`` and ``output_gcs_uri``. The SDK writes query input and output
through Google Cloud Storage. By default, the operator waits for the query job to
complete and returns the serialized query job result. Set ``retrieve_result`` to
``True`` in ``check_config`` to return the query job result from Google Cloud Storage.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_agent_engine.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_run_query_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_run_query_job_operator]

The same operation can be performed in the deferrable mode.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_agent_engine.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_run_query_job_operator_deferrable]
    :end-before: [END how_to_cloud_vertex_ai_run_query_job_operator_deferrable]

To let an agent running under Common AI's ``AgentOperator`` consult an Agent Engine as one of
its tools, use
:class:`~airflow.providers.google.cloud.hooks.vertex_ai.agent_engine.AgentEngineHook`.
It implements the Common AI managed-agent contract over ``query_reasoning_engine``, so
``hook.agent(resource_name)`` can be passed to a ``ManagedAgentToolset`` or combined with agents
on other clouds in a ``FailoverManagedAgentClient``. The hook needs the ``common.ai`` extra of
this provider, which installs ``apache-airflow-providers-common-ai`` and therefore requires
Airflow 3. The agent is the engine's full resource name,
``projects/P/locations/L/reasoningEngines/ID``, so one hook reaches engines in several projects
and regions. A prompt is sent under ``input`` to the engine's ``query`` method; ``input_key`` and
``class_method`` in ``vendor_options`` change that per request. A mapping output with a string ``output`` field is the answer text, and
any other output is returned as JSON. Query *jobs* remain the domain of ``RunQueryJobOperator``,
which can defer.

.. code-block:: python

    from airflow.providers.common.ai.toolsets import ManagedAgentToolset
    from airflow.providers.google.cloud.hooks.vertex_ai.agent_engine import AgentEngineHook

    analyst = AgentEngineHook(gcp_conn_id="google_cloud_default").agent(
        "projects/my-project/locations/us-central1/reasoningEngines/1234567890"
    )
    toolset = ManagedAgentToolset(analyst, tool_name="ask_analyst", description="Answers revenue questions.")

To update an Agent Engine you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.agent_engine.UpdateAgentEngineOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_agent_engine.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_update_agent_engine_operator]
    :end-before: [END how_to_cloud_vertex_ai_update_agent_engine_operator]

To delete an Agent Engine you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.agent_engine.DeleteAgentEngineOperator`.
By default, the operator waits until the delete operation completes.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_agent_engine.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_agent_engine_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_agent_engine_operator]

Creating Datasets
^^^^^^^^^^^^^^^^^

To create a Google VertexAI dataset you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.dataset.CreateDatasetOperator`.
The operator returns dataset id in :ref:`XCom <concepts:xcom>` under ``dataset_id`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_dataset.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_dataset_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_dataset_operator]

After creating a dataset you can use it to import some data using
:class:`~airflow.providers.google.cloud.operators.vertex_ai.dataset.ImportDataOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_dataset.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_import_data_operator]
    :end-before: [END how_to_cloud_vertex_ai_import_data_operator]

To export dataset you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.dataset.ExportDataOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_dataset.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_export_data_operator]
    :end-before: [END how_to_cloud_vertex_ai_export_data_operator]

To delete dataset you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.dataset.DeleteDatasetOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_dataset.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_dataset_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_dataset_operator]

To get dataset you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.dataset.GetDatasetOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_dataset.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_get_dataset_operator]
    :end-before: [END how_to_cloud_vertex_ai_get_dataset_operator]

To get a dataset list you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.dataset.ListDatasetsOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_dataset.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_dataset_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_dataset_operator]

To update dataset you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.dataset.UpdateDatasetOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_dataset.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_update_dataset_operator]
    :end-before: [END how_to_cloud_vertex_ai_update_dataset_operator]

Creating a Training Jobs
^^^^^^^^^^^^^^^^^^^^^^^^

To create a Google Vertex AI training jobs you have three operators
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomContainerTrainingJobOperator`,
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomPythonPackageTrainingJobOperator`,
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomTrainingJobOperator`.
Each of them will wait for the operation to complete. The results of each operator will be a model
which was trained by user using these operators.

Preparation step

For each operator you must prepare and create dataset. Then put dataset id to ``dataset_id`` parameter in operator.

How to run a Custom Container Training Job
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomContainerTrainingJobOperator`

Before start running this Job you should create a docker image with training script inside. Documentation how to
create image you can find by this link: https://cloud.google.com/vertex-ai/docs/training/create-custom-container
After that you should put link to the image in ``container_uri`` parameter. Also you can type executing command
for container which will be created from this image in ``command`` parameter.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_custom_container.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_custom_container_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_custom_container_training_job_operator]

The :class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomContainerTrainingJobOperator`
also provides the deferrable mode:

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_custom_container.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_custom_container_training_job_operator_deferrable]
    :end-before: [END how_to_cloud_vertex_ai_create_custom_container_training_job_operator_deferrable]

How to run a Python Package Training Job
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomPythonPackageTrainingJobOperator`

Before start running this Job you should create a python package with training script inside. Documentation how to
create you can find by this link: https://cloud.google.com/vertex-ai/docs/training/create-python-pre-built-container
Next you should put link to the package in ``python_package_gcs_uri`` parameter, also ``python_module_name``
parameter should has the name of script which will run your training task.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_custom_job_python_package.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_custom_python_package_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_custom_python_package_training_job_operator]

The :class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomPythonPackageTrainingJobOperator`
also provides the deferrable mode:

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_custom_job_python_package.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_custom_python_package_training_job_operator_deferrable]
    :end-before: [END how_to_cloud_vertex_ai_create_custom_python_package_training_job_operator_deferrable]

How to run a Custom Training Job
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomTrainingJobOperator`.

To create and run a Custom Training Job you should put the path to your local training script inside the ``script_path`` parameter.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_custom_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_custom_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_custom_training_job_operator]

The same operation can be performed in the deferrable mode:

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_custom_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_custom_training_job_operator_deferrable]
    :end-before: [END how_to_cloud_vertex_ai_create_custom_training_job_operator_deferrable]

Additionally, you can create a new version of an existing Custom Training Job. It will replace the existing
Model with another version, instead of creating a new Model in the Model Registry.
This can be done by specifying the ``parent_model`` parameter when running a Custom Training Job.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_custom_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_custom_training_job_v2_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_custom_training_job_v2_operator]

The same operation can be performed in the deferrable mode:

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_custom_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_custom_training_job_v2_deferrable_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_custom_training_job_v2_deferrable_operator]


You can get a list of Training Jobs using
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.ListCustomTrainingJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_list_custom_jobs.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_custom_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_custom_training_job_operator]

If you wish to delete a Custom Training Job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.DeleteCustomTrainingJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_custom_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_custom_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_custom_training_job_operator]

Creating an AutoML Training Jobs
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To create a Google Vertex AI Auto ML training jobs you have four operators
:class:`~airflow.providers.google.cloud.operators.vertex_ai.auto_ml.CreateAutoMLForecastingTrainingJobOperator`
:class:`~airflow.providers.google.cloud.operators.vertex_ai.auto_ml.CreateAutoMLImageTrainingJobOperator`
:class:`~airflow.providers.google.cloud.operators.vertex_ai.auto_ml.CreateAutoMLTabularTrainingJobOperator`
:class:`~airflow.providers.google.cloud.operators.vertex_ai.generative_model.SupervisedFineTuningTrainOperator`
Each of them will wait for the operation to complete. The results of each operator will be a model
which was trained by user using these operators.

How to run AutoML Forecasting Training Job
:class:`~airflow.providers.google.cloud.operators.vertex_ai.auto_ml.CreateAutoMLForecastingTrainingJobOperator`

Before start running this Job you must prepare and create ``TimeSeries`` dataset. After that you should
put dataset id to ``dataset_id`` parameter in operator.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_auto_ml_forecasting_training.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_auto_ml_forecasting_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_auto_ml_forecasting_training_job_operator]

How to run AutoML Image Training Job
:class:`~airflow.providers.google.cloud.operators.vertex_ai.auto_ml.CreateAutoMLImageTrainingJobOperator`

Before start running this Job you must prepare and create ``Image`` dataset. After that you should
put dataset id to ``dataset_id`` parameter in operator.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_endpoint.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_auto_ml_image_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_auto_ml_image_training_job_operator]

To run AutoML image detection training job:

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_auto_ml_image_object_detection.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_auto_ml_image_object_detection_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_auto_ml_image_object_detection_training_job_operator]

How to run AutoML Tabular Training Job
:class:`~airflow.providers.google.cloud.operators.vertex_ai.auto_ml.CreateAutoMLTabularTrainingJobOperator`

Before start running this Job you must prepare and create ``Tabular`` dataset. After that you should
put dataset id to ``dataset_id`` parameter in operator.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_auto_ml_tabular_training.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_auto_ml_tabular_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_auto_ml_tabular_training_job_operator]

You can get a list of AutoML Training Jobs using
:class:`~airflow.providers.google.cloud.operators.vertex_ai.auto_ml.ListAutoMLTrainingJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_auto_ml_list_training.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_auto_ml_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_auto_ml_training_job_operator]

If you wish to delete a Auto ML Training Job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.auto_ml.DeleteAutoMLTrainingJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_auto_ml_forecasting_training.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_auto_ml_training_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_auto_ml_training_job_operator]

Creating a Batch Prediction Jobs
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To create a Google VertexAI Batch Prediction Job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.batch_prediction_job.CreateBatchPredictionJobOperator`.
The operator returns batch prediction job id in :ref:`XCom <concepts:xcom>` under ``batch_prediction_job_id`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_batch_prediction_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_batch_prediction_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_batch_prediction_job_operator]

Gemini models that are only available on the global or multi-regional endpoints can be used by
setting ``region`` to ``global`` or to a multi-region such as ``us``:

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_batch_prediction_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_batch_prediction_job_operator_global]
    :end-before: [END how_to_cloud_vertex_ai_create_batch_prediction_job_operator_global]

The :class:`~airflow.providers.google.cloud.operators.vertex_ai.batch_prediction_job.CreateBatchPredictionJobOperator`
also provides deferrable mode:

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_batch_prediction_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_batch_prediction_job_operator_def]
    :end-before: [END how_to_cloud_vertex_ai_create_batch_prediction_job_operator_def]


To delete batch prediction job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.batch_prediction_job.DeleteBatchPredictionJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_batch_prediction_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_batch_prediction_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_batch_prediction_job_operator]

To get a batch prediction job list you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.batch_prediction_job.ListBatchPredictionJobsOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_batch_prediction_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_batch_prediction_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_batch_prediction_job_operator]

Creating an Endpoint Service
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To create a Google VertexAI endpoint you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.endpoint_service.CreateEndpointOperator`.
The operator returns endpoint id in :ref:`XCom <concepts:xcom>` under ``endpoint_id`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_endpoint.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_endpoint_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_endpoint_operator]

After creating an endpoint you can use it to deploy some model using
:class:`~airflow.providers.google.cloud.operators.vertex_ai.endpoint_service.DeployModelOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_endpoint.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_deploy_model_operator]
    :end-before: [END how_to_cloud_vertex_ai_deploy_model_operator]

To un deploy model you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.endpoint_service.UndeployModelOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_endpoint.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_undeploy_model_operator]
    :end-before: [END how_to_cloud_vertex_ai_undeploy_model_operator]

To delete endpoint you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.endpoint_service.DeleteEndpointOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_endpoint.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_endpoint_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_endpoint_operator]

To get an endpoint list you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.endpoint_service.ListEndpointsOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_endpoint.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_endpoints_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_endpoints_operator]

Creating a Hyperparameter Tuning Jobs
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To create a Google VertexAI hyperparameter tuning job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.hyperparameter_tuning_job.CreateHyperparameterTuningJobOperator`.
The operator returns hyperparameter tuning job id in :ref:`XCom <concepts:xcom>` under ``hyperparameter_tuning_job_id`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_hyperparameter_tuning_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_hyperparameter_tuning_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_hyperparameter_tuning_job_operator]

:class:`~airflow.providers.google.cloud.operators.vertex_ai.hyperparameter_tuning_job.CreateHyperparameterTuningJobOperator`
also supports deferrable mode:

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_hyperparameter_tuning_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_hyperparameter_tuning_job_operator_deferrable]
    :end-before: [END how_to_cloud_vertex_ai_create_hyperparameter_tuning_job_operator_deferrable]

To delete hyperparameter tuning job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.hyperparameter_tuning_job.DeleteHyperparameterTuningJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_hyperparameter_tuning_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_hyperparameter_tuning_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_hyperparameter_tuning_job_operator]

To get hyperparameter tuning job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.hyperparameter_tuning_job.GetHyperparameterTuningJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_hyperparameter_tuning_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_get_hyperparameter_tuning_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_get_hyperparameter_tuning_job_operator]

To get a hyperparameter tuning job list you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.hyperparameter_tuning_job.ListHyperparameterTuningJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_hyperparameter_tuning_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_hyperparameter_tuning_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_hyperparameter_tuning_job_operator]

Creating a Model Service
^^^^^^^^^^^^^^^^^^^^^^^^

To upload a Google VertexAI model you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.UploadModelOperator`.
The operator returns model id in :ref:`XCom <concepts:xcom>` under ``model_id`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_upload_model_operator]
    :end-before: [END how_to_cloud_vertex_ai_upload_model_operator]

To export model you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.ExportModelOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_export_model_operator]
    :end-before: [END how_to_cloud_vertex_ai_export_model_operator]

To delete model you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.DeleteModelOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_model_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_model_operator]

To get a model list you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.ListModelsOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_models_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_models_operator]

To retrieve model by its ID you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.GetModelOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_get_model_operator]
    :end-before: [END how_to_cloud_vertex_ai_get_model_operator]

To list all model versions you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.ListModelVersionsOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_model_versions_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_model_versions_operator]

To set a specific version of model as a default one you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.SetDefaultVersionOnModelOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_set_version_as_default_operator]
    :end-before: [END how_to_cloud_vertex_ai_set_version_as_default_operator]

To add aliases to specific version of model you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.AddVersionAliasesOnModelOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_add_version_aliases_operator]
    :end-before: [END how_to_cloud_vertex_ai_add_version_aliases_operator]

To delete aliases from specific version of model you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.DeleteVersionAliasesOnModelOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_version_aliases_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_version_aliases_operator]

To delete specific version of model you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.model_service.DeleteModelVersionOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_model_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_version_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_version_operator]

Running a Colab Enterprise notebook
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Use :class:`~airflow.providers.google.cloud.operators.vertex_ai.notebook_service.CreateNotebookExecutionJobOperator`
to run a notebook and wait for it to finish. Pass the fields of the Vertex AI Python SDK's
``NotebookExecutionJob`` as a dictionary. The operator returns the full job resource name
through XCom only when the job reaches ``JOB_STATE_SUCCEEDED``. Colab Enterprise writes the
executed notebook to Cloud Storage.

Upload an ``.ipynb`` file to ``notebook_uri`` and choose a Cloud Storage folder for ``output_uri``.
Set ``PROJECT_ID`` and ``REGION``, then choose a ``display_name`` and ``service_account``. The Airflow identity
needs permission to create and get notebook execution jobs and to act as the service account.
The service account needs to read the notebook and write the output. See Google's
`Colab Enterprise prerequisites <https://docs.cloud.google.com/colab/docs/schedule-notebook-run>`__
for the required APIs and permissions.

This example enables internet access on the execution VM. For a private environment, configure
a network with access to the Google APIs and any services the notebook uses.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_notebook_execution_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_notebook_execution_job]
    :end-before: [END how_to_cloud_vertex_ai_create_notebook_execution_job]

Set ``deferrable=True`` to let the triggerer monitor the job while the worker slot is free.
The example allows 600 seconds for the notebook run and 20 minutes for the entire Airflow task,
including time in the queue at Vertex AI. By default, Vertex AI limits notebook execution to
24 hours. Airflow imposes no task timeout unless you set the task's ``execution_timeout`` or
configure ``[core] default_task_execution_timeout``.

Each request to submit the job or check its state has a 60-second timeout. Stopping the task
does not cancel the remote job, and each task retry submits a new execution.

Running a Pipeline Jobs
^^^^^^^^^^^^^^^^^^^^^^^

To run a Google VertexAI Pipeline Job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.pipeline_job.RunPipelineJobOperator`.
The operator returns pipeline job id in :ref:`XCom <concepts:xcom>` under ``pipeline_job_id`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_pipeline_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_run_pipeline_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_run_pipeline_job_operator]

To delete pipeline job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.pipeline_job.DeletePipelineJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_pipeline_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_pipeline_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_pipeline_job_operator]

To get pipeline job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.pipeline_job.GetPipelineJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_pipeline_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_get_pipeline_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_get_pipeline_job_operator]

To get a pipeline job list you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.pipeline_job.ListPipelineJobOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_pipeline_job.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_pipeline_job_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_pipeline_job_operator]

Interacting with Generative AI
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To evaluate a model you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.generative_model.RunEvaluationOperator`.
The operator returns the evaluation summary metrics in :ref:`XCom <concepts:xcom>` under ``summary_metrics`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/gen_ai/example_gen_ai_generative_model.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_run_evaluation_operator]
    :end-before: [END how_to_cloud_vertex_ai_run_evaluation_operator]


Interacting with Vertex AI Feature Store
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To create feature online store you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.feature_store.CreateFeatureOnlineStoreOperator`.
The operator creation results in :ref:`XCom <concepts:xcom>` under ``return_value`` key.

The ``feature_online_store``, ``feature_view`` and ``data_key`` parameters of the Feature Store operators
accept either the ``google.cloud.aiplatform_v1beta1`` message objects or equivalent dictionaries.
Dictionaries keep ``google.cloud.aiplatform_v1beta1`` out of Dag parsing, which can otherwise
exceed ``dagbag_import_timeout``.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_feature_store.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_feature_online_store_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_feature_online_store_operator]

To create feature store view you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.feature_store.CreateFeatureViewOperator`.
The operator creation results in :ref:`XCom <concepts:xcom>` under ``return_value`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_feature_store.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_feature_view_store_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_feature_view_store_operator]

To feature online store you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.feature_store.GetFeatureOnlineStoreOperator`.
The operator creation results in :ref:`XCom <concepts:xcom>` under ``return_value`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_feature_store.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_get_feature_online_store_operator]
    :end-before: [END how_to_cloud_vertex_ai_get_feature_online_store_operator]

To get a feature view sync job you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.feature_store.GetFeatureViewSyncOperator`.
The operator returns sync job results in :ref:`XCom <concepts:xcom>` under ``return_value`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_feature_store.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_feature_store_get_feature_view_sync_operator]
    :end-before: [END how_to_cloud_vertex_ai_feature_store_get_feature_view_sync_operator]

To sync a feature view you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.feature_store.SyncFeatureViewOperator`.
The operator returns the sync job name in :ref:`XCom <concepts:xcom>` under ``return_value`` key.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_feature_store.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_feature_store_sync_feature_view_operator]
    :end-before: [END how_to_cloud_vertex_ai_feature_store_sync_feature_view_operator]

To check if Feature View Sync succeeded you can use
:class:`~airflow.providers.google.cloud.sensors.vertex_ai.FeatureViewSyncSensor`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_feature_store.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_feature_store_feature_view_sync_sensor]
    :end-before: [END how_to_cloud_vertex_ai_feature_store_feature_view_sync_sensor]

To check feature values data you can use the
:class:`~airflow.providers.google.cloud.sensors.vertex_ai.FetchFeatureValuesOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_feature_store.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_fetch_feature_values_operator]
    :end-before: [END how_to_cloud_vertex_ai_fetch_feature_values_operator]

To delete the feature view you can use
:class:`~airflow.providers.google.cloud.sensors.vertex_ai.DeleteFeatureViewOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_feature_store.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_feature_view_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_feature_view_operator]

To delete the feature online store you can use
:class:`~airflow.providers.google.cloud.sensors.vertex_ai.DeleteFeatureOnlineStoreOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_feature_store.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_feature_online_store_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_feature_online_store_operator]

Interacting with Ray on Vertex AI Cluster
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To create a Ray cluster you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.ray.CreateRayClusterOperator`.

Please note that you need to specify python_version and ray_version in :class:`~airflow.providers.google.cloud.operators.vertex_ai.ray.CreateRayClusterOperator`.
Currently supported versions of ray package in ray cluster are: 2.9.3, 2.33, 2.42.
For more information you can check: https://github.com/googleapis/python-aiplatform/blob/main/setup.py#L101

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_ray.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_ray_cluster_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_ray_cluster_operator]

To delete cluster you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.ray.DeleteRayClusterOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_ray.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_ray_cluster_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_ray_cluster_operator]

To get cluster you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.ray.GetRayClusterOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_ray.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_get_ray_cluster_operator]
    :end-before: [END how_to_cloud_vertex_ai_get_ray_cluster_operator]

To get a list of clusters you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.ray.ListRayClustersOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_ray.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_ray_clusters_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_ray_clusters_operator]

To update cluster you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.ray.UpdateRayClusterOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_ray.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_update_ray_cluster_operator]
    :end-before: [END how_to_cloud_vertex_ai_update_ray_cluster_operator]

Interacting with experiment
^^^^^^^^^^^^^^^^^^^^^^^^^^^

To create experiment you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.experiment_service.CreateExperimentOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_experiment_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_experiment_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_experiment_operator]

To delete experiment you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.experiment_service.DeleteExperimentOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_experiment_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_experiment_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_experiment_operator]

Interacting with experiment run
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
To create experiment run you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.experiment_service.CreateExperimentRunOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_experiment_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_create_experiment_run_operator]
    :end-before: [END how_to_cloud_vertex_ai_create_experiment_run_operator]

To get all experiment runs in experiment you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.experiment_service.ListExperimentRunsOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_experiment_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_list_experiment_run_operator]
    :end-before: [END how_to_cloud_vertex_ai_list_experiment_run_operator]

To update state of the experiment run you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.experiment_service.UpdateExperimentRunStatusOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_experiment_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_update_experiment_run_state_operator]
    :end-before: [END how_to_cloud_vertex_ai_update_experiment_run_state_operator]

To delete experiment run you can use
:class:`~airflow.providers.google.cloud.operators.vertex_ai.experiment_service.DeleteExperimentRunOperator`.

.. exampleinclude:: /../../google/tests/system/google/cloud/vertex_ai/example_vertex_ai_experiment_service.py
    :language: python
    :dedent: 4
    :start-after: [START how_to_cloud_vertex_ai_delete_experiment_run_operator]
    :end-before: [END how_to_cloud_vertex_ai_delete_experiment_run_operator]

Use Private Service Connect interface
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

You can configure Private Service Connect interface connections for
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomContainerTrainingJobOperator`,
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomPythonPackageTrainingJobOperator`,
:class:`~airflow.providers.google.cloud.operators.vertex_ai.custom_job.CreateCustomTrainingJobOperator` and
:class:`~airflow.providers.google.cloud.operators.vertex_ai.ray.CreateRayClusterOperator`
operators in Vertex AI. For doing it you must first configure the PSC interface by following the provided
`documentation <https://cloud.google.com/vertex-ai/docs/general/vpc-psc-i-setup>`__.
Then, specify the PSC configuration in the ``psc_interface_config`` parameter.


Reference
^^^^^^^^^

For further information, look at:

* `Client Library Documentation <https://googleapis.dev/python/aiplatform/latest/index.html>`__
* `Product Documentation <https://cloud.google.com/ai-platform/docs>`__

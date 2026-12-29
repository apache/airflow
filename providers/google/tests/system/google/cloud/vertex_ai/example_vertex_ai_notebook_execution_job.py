# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Run a Colab Enterprise notebook from Cloud Storage."""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.google.cloud.operators.vertex_ai.notebook_service import (
    CreateNotebookExecutionJobOperator,
)
from airflow.sdk import DAG

PROJECT_ID = os.environ.get("SYSTEM_TESTS_GCP_PROJECT", "example-project")
REGION = "us-central1"
NOTEBOOK_URI = os.environ.get("SYSTEM_TESTS_GCP_NOTEBOOK_URI", "gs://example-bucket/input.ipynb")
OUTPUT_URI = os.environ.get("SYSTEM_TESTS_GCP_NOTEBOOK_OUTPUT_URI", "gs://example-bucket/output/")
SERVICE_ACCOUNT = os.environ.get(
    "SYSTEM_TESTS_GCP_NOTEBOOK_SERVICE_ACCOUNT", f"notebook@{PROJECT_ID}.iam.gserviceaccount.com"
)

with DAG(
    dag_id="vertex_ai_notebook_execution_job",
    schedule="@once",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["example", "google", "vertex_ai"],
) as dag:
    # [START how_to_cloud_vertex_ai_create_notebook_execution_job]
    run_notebook = CreateNotebookExecutionJobOperator(
        task_id="run_notebook",
        project_id=PROJECT_ID,
        region=REGION,
        notebook_execution_job={
            "display_name": "airflow-notebook-{{ ts_nodash }}",
            "gcs_notebook_source": {"uri": NOTEBOOK_URI},
            "gcs_output_uri": OUTPUT_URI,
            "service_account": SERVICE_ACCOUNT,
            "custom_environment_spec": {
                "machine_spec": {"machine_type": "e2-standard-4"},
                "persistent_disk_spec": {"disk_type": "pd-balanced", "disk_size_gb": 100},
                "network_spec": {"enable_internet_access": True},
            },
            "execution_timeout": "600s",
        },
        deferrable=True,
        execution_timeout=timedelta(minutes=20),
    )
    # [END how_to_cloud_vertex_ai_create_notebook_execution_job]

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

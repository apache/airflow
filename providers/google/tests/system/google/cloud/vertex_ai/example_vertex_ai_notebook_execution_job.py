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
from pathlib import Path
from uuid import uuid4

from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.hooks.vertex_ai.notebook_service import NotebookServiceHook
from airflow.providers.google.cloud.operators.vertex_ai.notebook_service import (
    CreateNotebookExecutionJobOperator,
)
from airflow.sdk import DAG, TriggerRule, task

PROJECT_ID = os.environ.get("SYSTEM_TESTS_GCP_PROJECT", "example-project")
REGION = "us-central1"
ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID", "default")
NOTEBOOK = Path(__file__).parent / "resources" / "notebook.ipynb"


@task
def create_bucket() -> str:
    name = f"airflow-colab-{ENV_ID}-{uuid4().hex[:12]}".lower().replace("_", "-")
    return GCSHook().create_bucket(
        bucket_name=name, project_id=PROJECT_ID, location=REGION, storage_class="STANDARD"
    )


@task
def prepare_notebook(bucket_name: str) -> str:
    with GCSHook().get_conn() as client:
        bucket = client.get_bucket(bucket_name)
        bucket.blob(NOTEBOOK.name).upload_from_filename(str(NOTEBOOK))
        return os.environ.get(
            "SYSTEM_TESTS_GCP_NOTEBOOK_SERVICE_ACCOUNT",
            f"{bucket.project_number}-compute@developer.gserviceaccount.com",
        )


@task(trigger_rule=TriggerRule.ALL_DONE)
def clean_up(bucket_name: str | None) -> None:
    if not bucket_name:
        return
    try:
        # Failed executions have no return XCom. The unique bucket name identifies this run's jobs.
        with NotebookServiceHook().get_notebook_service_client(REGION) as client:
            jobs = client.list_notebook_execution_jobs(
                request={
                    "parent": client.common_location_path(PROJECT_ID, REGION),
                    "filter": f'displayName="{bucket_name}"',
                }
            )
            for job in jobs:
                if job.gcs_notebook_source.uri == f"gs://{bucket_name}/{NOTEBOOK.name}":
                    client.delete_notebook_execution_job(name=job.name).result(timeout=300)
    finally:
        GCSHook().delete_bucket(bucket_name=bucket_name, force=True)


with DAG(
    dag_id="vertex_ai_notebook_execution_job",
    schedule="@once",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["example", "google", "vertex_ai"],
) as dag:
    bucket_name = create_bucket()
    service_account = prepare_notebook(bucket_name)
    notebook_uri = f"gs://{bucket_name}/{NOTEBOOK.name}"
    output_uri = f"gs://{bucket_name}/output/"
    display_name = bucket_name

    # [START how_to_cloud_vertex_ai_create_notebook_execution_job]
    run_notebook = CreateNotebookExecutionJobOperator(
        task_id="run_notebook",
        project_id=PROJECT_ID,
        region=REGION,
        notebook_execution_job={
            "display_name": display_name,
            "gcs_notebook_source": {"uri": notebook_uri},
            "gcs_output_uri": output_uri,
            "service_account": service_account,
            "custom_environment_spec": {
                "machine_spec": {"machine_type": "e2-standard-4"},
                "persistent_disk_spec": {"disk_type": "pd-balanced", "disk_size_gb": 100},
                "network_spec": {"enable_internet_access": True},
            },
            "execution_timeout": "600s",
        },
        execution_timeout=timedelta(minutes=20),
    )
    # [END how_to_cloud_vertex_ai_create_notebook_execution_job]

    run_notebook >> clean_up(bucket_name)

    from tests_common.test_utils.watcher import watcher

    list(dag.tasks) >> watcher()

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

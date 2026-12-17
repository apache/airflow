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
from __future__ import annotations

from datetime import datetime

from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator, S3DeleteBucketOperator
from airflow.providers.amazon.aws.transfers.azure_blob_to_s3 import AzureBlobStorageToS3Operator
from airflow.providers.common.compat.sdk import DAG, chain, task
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

try:
    from airflow.sdk import TriggerRule
except ImportError:
    # Compatibility for Airflow < 3.1
    from airflow.utils.trigger_rule import TriggerRule  # type: ignore[no-redef,attr-defined]

from system.amazon.aws.utils import SystemTestContextBuilder

sys_test_context_task = SystemTestContextBuilder().build()

DAG_ID = "example_azure_blob_to_s3"


@task
def create_azure_container(container_name: str):
    WasbHook().load_string("Hello from Airflow", container_name, "test-blob", create_container=True)


@task(trigger_rule=TriggerRule.ALL_DONE)
def delete_azure_container(container_name: str):
    WasbHook().delete_container(container_name)


with DAG(
    dag_id=DAG_ID,
    schedule="@once",
    start_date=datetime(2021, 1, 1),
    catchup=False,
) as dag:
    test_context = sys_test_context_task()
    env_id = test_context["ENV_ID"]

    s3_bucket = f"{env_id}-azure-blob-to-s3-bucket"
    s3_key = f"{env_id}-azure-blob-to-s3-key"
    s3_key_url = f"s3://{s3_bucket}/{s3_key}"
    azure_container_name = f"{env_id}-azure-blob-to-s3-container"

    create_s3_bucket = S3CreateBucketOperator(task_id="create_s3_bucket", bucket_name=s3_bucket)

    create_container = create_azure_container(azure_container_name)

    # [START howto_transfer_azure_blob_to_s3]
    azure_blob_to_s3 = AzureBlobStorageToS3Operator(
        task_id="azure_blob_to_s3",
        container_name=azure_container_name,
        dest_s3_key=s3_key_url,
    )
    # [END howto_transfer_azure_blob_to_s3]

    delete_s3_bucket = S3DeleteBucketOperator(
        task_id="delete_s3_bucket",
        bucket_name=s3_bucket,
        force_delete=True,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    delete_container = delete_azure_container(azure_container_name)

    chain(
        # TEST SETUP
        test_context,
        create_s3_bucket,
        create_container,
        # TEST BODY
        azure_blob_to_s3,
        # TEST TEARDOWN
        delete_container,
        delete_s3_bucket,
    )

    from tests_common.test_utils.watcher import watcher

    # This test needs watcher in order to properly mark success/failure
    # when "tearDown" task with trigger rule is part of the DAG
    list(dag.tasks) >> watcher()

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)

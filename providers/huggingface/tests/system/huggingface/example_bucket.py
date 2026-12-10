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
"""Upload and download a small file using a temporary Hugging Face Bucket."""

from __future__ import annotations

import os
import tempfile
import uuid
from pathlib import Path

from airflow.providers.common.compat.sdk import TriggerRule
from airflow.providers.huggingface.hooks.huggingface import HuggingFaceHook
from airflow.providers.huggingface.operators.datasets import HuggingFaceBucketOperator
from airflow.sdk import DAG, task

NAMESPACE = os.environ.get("HF_TEST_HUB_ORG", "airflow-hf")
BUCKET_ID = f"{NAMESPACE}/airflow-provider-bucket-{uuid.uuid4().hex}"
CONN_ID = os.environ.get("HF_TEST_HUB_CONN_ID", "huggingface_default")


with DAG(dag_id="huggingface_system_bucket", schedule="@once", tags=["huggingface", "system-test"]) as dag:

    @task
    def create_temporary_bucket():
        HuggingFaceHook(CONN_ID).get_conn().create_bucket(BUCKET_ID, private=True)
        return BUCKET_ID

    @task
    def verify_bucket_sync(bucket_id: str):
        with tempfile.TemporaryDirectory(prefix="airflow-hf-bucket-system-") as temp_dir:
            root = Path(temp_dir)
            source = root / "source"
            destination = root / "destination"
            source.mkdir()
            (source / "fixture.txt").write_text("bucket round trip", encoding="utf-8")
            HuggingFaceBucketOperator(
                task_id="upload_fixture",
                source=str(source),
                destination=f"hf://buckets/{bucket_id}/airflow-test",
                huggingface_conn_id=CONN_ID,
            ).execute({})
            HuggingFaceBucketOperator(
                task_id="download_fixture",
                source=f"hf://buckets/{bucket_id}/airflow-test",
                destination=str(destination),
                huggingface_conn_id=CONN_ID,
            ).execute({})
            if (destination / "fixture.txt").read_text(encoding="utf-8") != "bucket round trip":
                raise AssertionError("Downloaded Bucket file did not match the uploaded fixture")

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def delete_temporary_bucket():
        HuggingFaceHook(CONN_ID).get_conn().delete_bucket(BUCKET_ID, missing_ok=True)

    created_bucket = create_temporary_bucket()
    verified_sync = verify_bucket_sync(created_bucket)
    cleanup = delete_temporary_bucket()
    created_bucket >> verified_sync >> cleanup

    from tests_common.test_utils.watcher import watcher

    [created_bucket, verified_sync, cleanup] >> watcher()


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

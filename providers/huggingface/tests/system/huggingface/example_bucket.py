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
"""Verify file synchronization with a temporary Hugging Face Bucket."""

from __future__ import annotations

import os
import shutil
import tempfile
import uuid
from pathlib import Path

from airflow.providers.common.compat.sdk import TriggerRule
from airflow.providers.huggingface.hooks.huggingface import HuggingFaceHook
from airflow.providers.huggingface.operators.buckets import HuggingFaceBucketOperator
from airflow.sdk import DAG, task

NAMESPACE = os.environ.get("HF_TEST_HUB_ORG", "airflow-hf")
SYSTEM_TESTS_ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID") or uuid.uuid4().hex
BUCKET_ID = f"{NAMESPACE}/airflow-provider-bucket-{SYSTEM_TESTS_ENV_ID}"
BUCKET_URI = f"hf://buckets/{BUCKET_ID}/airflow-test"
CONN_ID = os.environ.get("HF_TEST_HUB_CONN_ID", "huggingface_default")
LOCAL_ROOT = Path(tempfile.gettempdir()) / f"airflow-hf-bucket-system-{SYSTEM_TESTS_ENV_ID}"


with DAG(dag_id="huggingface_system_bucket", schedule="@once", tags=["huggingface", "system-test"]) as dag:

    @task
    def create_temporary_bucket() -> str:
        HuggingFaceHook(CONN_ID).get_conn().create_bucket(BUCKET_ID, private=True)
        return BUCKET_ID

    @task
    def prepare_local_files() -> None:
        shutil.rmtree(LOCAL_ROOT, ignore_errors=True)
        root = LOCAL_ROOT
        seed = root / "seed"
        update = root / "update"
        excluded = root / "excluded"
        for directory in (seed, update, excluded):
            directory.mkdir(parents=True)
        (seed / "keep.txt").write_text("initial content", encoding="utf-8")
        (seed / "stale.txt").write_text("keep until delete is enabled", encoding="utf-8")
        (seed / "excluded.txt").write_text("filtered out", encoding="utf-8")
        (update / "keep.txt").write_text("updated content with a new revision", encoding="utf-8")
        (excluded / "excluded.txt").write_text("filtered out", encoding="utf-8")

    @task
    def verify_bucket_sync(
        after_default_directory: str,
        after_dry_run_directory: str,
        after_delete_directory: str,
        seed_upload_result: str,
        update_upload_result: str,
        default_download_result: str,
        dry_run_result: str,
        dry_run_download_result: str,
        excluded_upload_result: str,
        delete_result: str,
        final_download_result: str,
    ) -> None:
        results = (
            seed_upload_result,
            update_upload_result,
            default_download_result,
            dry_run_result,
            dry_run_download_result,
            excluded_upload_result,
            delete_result,
            final_download_result,
        )
        if any(result != BUCKET_URI for result in results):
            raise AssertionError("Bucket operators must return the Bucket URI through XCom")

        after_default = Path(after_default_directory)
        if (after_default / "keep.txt").read_text(encoding="utf-8") != "updated content with a new revision":
            raise AssertionError("Downloaded Bucket file did not match the latest uploaded content")
        if (after_default / "stale.txt").read_text(encoding="utf-8") != "keep until delete is enabled":
            raise AssertionError("Default sync unexpectedly deleted a remote file")
        if (after_default / "excluded.txt").exists():
            raise AssertionError("The excluded file was uploaded to the Bucket")

        after_dry_run = Path(after_dry_run_directory)
        if not (after_dry_run / "stale.txt").exists():
            raise AssertionError("Dry-run sync unexpectedly deleted a remote file")

        after_delete = Path(after_delete_directory)
        if (after_delete / "stale.txt").exists():
            raise AssertionError("Sync with delete enabled did not remove the stale remote file")
        if (after_delete / "keep.txt").read_text(encoding="utf-8") != "updated content with a new revision":
            raise AssertionError("The expected file was missing after sync with delete enabled")
        if (after_delete / "excluded.txt").read_text(encoding="utf-8") != "filtered out":
            raise AssertionError("Delete sync removed a destination file filtered out by exclude")

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def cleanup_temporary_resources(
        created_bucket: str | None,
        local_root: str | None,
    ) -> None:
        try:
            if created_bucket:
                HuggingFaceHook(CONN_ID).get_conn().delete_bucket(created_bucket, missing_ok=True)
        finally:
            if local_root:
                shutil.rmtree(local_root, ignore_errors=True)

    created_bucket = create_temporary_bucket()
    prepare_files = prepare_local_files()
    created_bucket >> prepare_files

    seed_upload = HuggingFaceBucketOperator(
        task_id="upload_seed_files",
        source=str(LOCAL_ROOT / "seed"),
        destination=BUCKET_URI,
        include=["*.txt"],
        exclude=["excluded.txt"],
        huggingface_conn_id=CONN_ID,
    )
    update_upload = HuggingFaceBucketOperator(
        task_id="upload_update_without_delete",
        source=str(LOCAL_ROOT / "update"),
        destination=BUCKET_URI,
        huggingface_conn_id=CONN_ID,
    )
    default_download = HuggingFaceBucketOperator(
        task_id="download_after_default_sync",
        source=BUCKET_URI,
        destination=str(LOCAL_ROOT / "after-default"),
        huggingface_conn_id=CONN_ID,
    )
    dry_run_delete = HuggingFaceBucketOperator(
        task_id="dry_run_delete",
        source=str(LOCAL_ROOT / "update"),
        destination=BUCKET_URI,
        exclude=["excluded.txt"],
        delete=True,
        dry_run=True,
        huggingface_conn_id=CONN_ID,
    )
    dry_run_download = HuggingFaceBucketOperator(
        task_id="download_after_dry_run",
        source=BUCKET_URI,
        destination=str(LOCAL_ROOT / "after-dry-run"),
        huggingface_conn_id=CONN_ID,
    )
    delete_stale = HuggingFaceBucketOperator(
        task_id="delete_stale_files",
        source=str(LOCAL_ROOT / "update"),
        destination=BUCKET_URI,
        exclude=["excluded.txt"],
        delete=True,
        huggingface_conn_id=CONN_ID,
    )
    upload_excluded_file = HuggingFaceBucketOperator(
        task_id="upload_excluded_file",
        source=str(LOCAL_ROOT / "excluded"),
        destination=BUCKET_URI,
        huggingface_conn_id=CONN_ID,
    )
    final_download = HuggingFaceBucketOperator(
        task_id="download_after_delete",
        source=BUCKET_URI,
        destination=str(LOCAL_ROOT / "after-delete"),
        huggingface_conn_id=CONN_ID,
    )

    created_bucket >> seed_upload
    prepare_files >> seed_upload
    seed_upload >> update_upload >> default_download >> dry_run_delete
    dry_run_delete >> dry_run_download >> upload_excluded_file >> delete_stale >> final_download
    verified = verify_bucket_sync(
        str(LOCAL_ROOT / "after-default"),
        str(LOCAL_ROOT / "after-dry-run"),
        str(LOCAL_ROOT / "after-delete"),
        seed_upload.output,
        update_upload.output,
        default_download.output,
        dry_run_delete.output,
        dry_run_download.output,
        upload_excluded_file.output,
        delete_stale.output,
        final_download.output,
    )

    cleanup = cleanup_temporary_resources(created_bucket, str(LOCAL_ROOT))
    [created_bucket, verified] >> cleanup

    from tests_common.test_utils.watcher import watcher

    [
        created_bucket,
        seed_upload,
        update_upload,
        default_download,
        dry_run_delete,
        dry_run_download,
        upload_excluded_file,
        delete_stale,
        final_download,
        verified,
        cleanup,
    ] >> watcher()


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

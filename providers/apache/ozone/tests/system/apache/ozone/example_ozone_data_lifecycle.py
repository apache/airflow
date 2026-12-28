#!/usr/bin/env python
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

"""
Complete Data Lifecycle Management Example DAG

This DAG demonstrates a complete data lifecycle workflow:
1. Seeds a landing file under incoming/ and lists it (OzoneListOperator)
2. Runs a processing step over the discovered list of files
3. Copies processed files to an archive bucket (OzoneCopyOperator)
4. Creates a disaster-recovery snapshot (OzoneBackupOperator)
5. Deletes keys under incoming/
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import PurePosixPath

from airflow.providers.apache.ozone.operators.ozone import (
    OzoneCopyOperator,
    OzoneCreateBucketOperator,
    OzoneCreatePathOperator,
    OzoneCreateVolumeOperator,
    OzoneDeleteKeyOperator,
    OzoneListOperator,
    OzoneUploadContentOperator,
)
from airflow.providers.apache.ozone.transfers.ozone_backup import OzoneBackupOperator

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, timezone

if AIRFLOW_V_3_0_PLUS:
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.sdk import DAG, TaskGroup
    from airflow.sdk.definitions.param import Param
else:
    from airflow import DAG  # type: ignore[attr-defined,no-redef]
    from airflow.models.param import Param  # type: ignore[no-redef]
    from airflow.operators.bash import BashOperator  # type: ignore[no-redef]
    from airflow.utils.task_group import TaskGroup  # type: ignore[attr-defined,no-redef]

DEFAULT_OM_HOST = os.getenv("OZONE_EXAMPLE_OM_HOST") or "om"
DEFAULT_CONN_ID = os.getenv("OZONE_EXAMPLE_LIFECYCLE_CONN_ID") or "ozone_admin_default"
DEFAULT_LANDING_VOLUME = os.getenv("OZONE_EXAMPLE_LIFECYCLE_LANDING_VOLUME") or "landing"
DEFAULT_LANDING_BUCKET = os.getenv("OZONE_EXAMPLE_LIFECYCLE_LANDING_BUCKET") or "raw"
DEFAULT_ARCHIVE_VOLUME = os.getenv("OZONE_EXAMPLE_LIFECYCLE_ARCHIVE_VOLUME") or "archive"
DEFAULT_ARCHIVE_BUCKET = os.getenv("OZONE_EXAMPLE_LIFECYCLE_ARCHIVE_BUCKET") or "processed"
DEFAULT_SNAPSHOT_PREFIX = os.getenv("OZONE_EXAMPLE_LIFECYCLE_SNAPSHOT_PREFIX") or "snap"

with DAG(
    dag_id="example_ozone_data_lifecycle",
    start_date=timezone.datetime(2025, 1, 1),
    catchup=False,
    schedule=None,
    tags=["ozone", "example"],
    params={
        "om_host": Param(DEFAULT_OM_HOST, type="string", title="OM host / Ozone authority"),
        "lifecycle_conn_id": Param(DEFAULT_CONN_ID, type="string", title="Ozone connection ID"),
        "landing_volume": Param(DEFAULT_LANDING_VOLUME, type="string", title="Landing volume"),
        "landing_bucket": Param(DEFAULT_LANDING_BUCKET, type="string", title="Landing bucket"),
        "archive_volume": Param(DEFAULT_ARCHIVE_VOLUME, type="string", title="Archive volume"),
        "archive_bucket": Param(DEFAULT_ARCHIVE_BUCKET, type="string", title="Archive bucket"),
        "snapshot_prefix": Param(
            DEFAULT_SNAPSHOT_PREFIX,
            type="string",
            title="Snapshot name prefix",
            description="Run date suffix is added automatically as ds_nodash.",
        ),
    },
    doc_md="""
    ### Data Lifecycle Example

    This DAG demonstrates a complete data lifecycle management workflow:
    1. **Seed / List**: Writes a demo file under ``incoming/`` and lists it.
    2. **Process**: Runs a processing step over the file list from XCom.
    3. **Archive**: Copies files into a date-partitioned archive bucket
       using `OzoneCopyOperator`.
    4. **Backup**: Creates a disaster-recovery snapshot of the archive bucket.
    5. **Cleanup**: Deletes keys under ``incoming/``.

    Runtime values can be overridden from the Trigger UI or via `dag_run.conf`.
    """,
) as dag:
    LANDING_BUCKET_PATH = (
        f"ofs://{{{{ params.om_host }}}}/"
        f"{PurePosixPath('{{ params.landing_volume }}', '{{ params.landing_bucket }}')}"
    )
    LANDING_DATA_PATH = f"{LANDING_BUCKET_PATH}/incoming"
    LANDING_FILE = f"{LANDING_DATA_PATH}/in.txt"
    ARCHIVE_BASE_PATH = (
        f"ofs://{{{{ params.om_host }}}}/"
        f"{PurePosixPath('{{ params.archive_volume }}', '{{ params.archive_bucket }}')}"
    )

    # 0. Ensure required volumes and buckets exist.
    create_landing_volume = OzoneCreateVolumeOperator(
        task_id="create_landing_volume",
        volume_name="{{ params.landing_volume }}",
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        execution_timeout=timedelta(minutes=1),
    )
    create_archive_volume = OzoneCreateVolumeOperator(
        task_id="create_archive_volume",
        volume_name="{{ params.archive_volume }}",
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        execution_timeout=timedelta(minutes=1),
    )

    create_landing_bucket = OzoneCreateBucketOperator(
        task_id="create_landing_bucket",
        volume_name="{{ params.landing_volume }}",
        bucket_name="{{ params.landing_bucket }}",
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        execution_timeout=timedelta(minutes=1),
    )
    create_archive_bucket = OzoneCreateBucketOperator(
        task_id="create_archive_bucket",
        volume_name="{{ params.archive_volume }}",
        bucket_name="{{ params.archive_bucket }}",
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        execution_timeout=timedelta(minutes=1),
    )

    # 1. Seed a demo file under incoming/ so list/archive/cleanup have data.
    create_landing_dir = OzoneCreatePathOperator(
        task_id="create_landing_dir",
        path=LANDING_DATA_PATH,
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        execution_timeout=timedelta(minutes=1),
    )
    seed_landing_file = OzoneUploadContentOperator(
        task_id="seed_landing_file",
        content="lifecycle demo",
        remote_path=LANDING_FILE,
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        if_exists="ignore",
        execution_timeout=timedelta(minutes=5),
    )

    # 2. List all files in the landing directory. The result is pushed to XComs.
    list_files_in_landing_zone = OzoneListOperator(
        task_id="list_files_in_landing_zone",
        path=LANDING_DATA_PATH,
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        execution_timeout=timedelta(minutes=1),
    )

    # 3. This TaskGroup emulates file processing in a single task.
    with TaskGroup(group_id="dynamic_file_processing") as processing_group:
        BashOperator(
            task_id="process_files",
            bash_command='echo "Processing files: $FILES"',
            env={"FILES": "{{ ti.xcom_pull(task_ids='list_files_in_landing_zone') }}"},
            append_env=True,
            execution_timeout=timedelta(minutes=1),
        )

    # 4. Create archive directory for date-based partitioning
    create_archive_dir = OzoneCreatePathOperator(
        task_id="create_archive_dir",
        path=ARCHIVE_BASE_PATH + "/ds={{ ds }}",
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        execution_timeout=timedelta(minutes=1),
    )

    # Ozone cannot rename across buckets.
    archive_files = OzoneCopyOperator(
        task_id="archive_landing_files",
        source_path=f"{LANDING_DATA_PATH}/*",
        dest_path=ARCHIVE_BASE_PATH + "/ds={{ ds }}",
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        if_exists="ignore",
        execution_timeout=timedelta(minutes=5),
    )

    # 6. Create a snapshot of the archive bucket for backup.
    backup_archive = OzoneBackupOperator(
        task_id="backup_archive_via_snapshot",
        volume="{{ params.archive_volume }}",
        bucket="{{ params.archive_bucket }}",
        snapshot_name="{{ params.snapshot_prefix }}-{{ ds_nodash }}",
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        execution_timeout=timedelta(minutes=5),
    )

    # 7. Cleanup original files from the landing data prefix, not bucket root.
    cleanup_landing_zone = OzoneDeleteKeyOperator(
        task_id="cleanup_landing_zone",
        path=f"{LANDING_DATA_PATH}/*",
        ozone_conn_id="{{ params.lifecycle_conn_id }}",
        execution_timeout=timedelta(minutes=1),
    )

    create_landing_volume >> create_landing_bucket >> create_landing_dir >> seed_landing_file
    create_archive_volume >> create_archive_bucket
    seed_landing_file >> list_files_in_landing_zone >> processing_group
    create_archive_bucket >> create_archive_dir
    processing_group >> create_archive_dir >> archive_files
    archive_files >> backup_archive >> cleanup_landing_zone

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example Dag with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)

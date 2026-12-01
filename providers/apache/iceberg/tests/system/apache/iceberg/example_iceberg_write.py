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
Write a Parquet file from object storage into an Iceberg table, replacing one day per run.

The Iceberg connection, ``iceberg_default`` unless ``ICEBERG_SYSTEM_TEST_CONN_ID`` names another,
must point at a catalog the test can create tables in. Set ``ICEBERG_SYSTEM_TEST_STAGING`` to an object-storage URI such as ``s3://bucket/staging``
to stage the file somewhere other than the local filesystem.
"""

from __future__ import annotations

import os
import tempfile
from datetime import datetime

from airflow.providers.apache.iceberg.hooks.iceberg import IcebergHook
from airflow.providers.apache.iceberg.operators.iceberg import IcebergWriteOperator
from airflow.sdk import DAG, ObjectStoragePath, task

DAG_ID = "example_iceberg_write"
ICEBERG_CONN_ID = os.environ.get("ICEBERG_SYSTEM_TEST_CONN_ID", "iceberg_default")
NAMESPACE = "airflow_system_tests"
TABLE_NAME = f"{NAMESPACE}.transactions"
BOOKING_DATE = "2026-11-30"
STAGING = os.environ.get("ICEBERG_SYSTEM_TEST_STAGING", f"file://{tempfile.gettempdir()}/{DAG_ID}")

with DAG(dag_id=DAG_ID, schedule=None, start_date=datetime(2026, 1, 1), catchup=False) as dag:

    @task
    def create_table_and_stage_file() -> str:
        import pyarrow as pa
        import pyarrow.parquet as pq
        from pyiceberg.partitioning import PartitionField, PartitionSpec
        from pyiceberg.schema import Schema
        from pyiceberg.transforms import IdentityTransform
        from pyiceberg.types import DoubleType, LongType, NestedField, StringType

        catalog = IcebergHook(ICEBERG_CONN_ID).catalog
        catalog.create_namespace_if_not_exists(NAMESPACE)
        catalog.create_table_if_not_exists(
            TABLE_NAME,
            schema=Schema(
                NestedField(1, "booking_date", StringType(), required=True),
                NestedField(2, "id", LongType(), required=True),
                NestedField(3, "amount", DoubleType(), required=False),
                NestedField(4, "_batch_id", StringType(), required=False),
            ),
            partition_spec=PartitionSpec(
                PartitionField(source_id=1, field_id=1000, transform=IdentityTransform(), name="booking_date")
            ),
        )
        staged = ObjectStoragePath(f"{STAGING}/booking_date={BOOKING_DATE}/data.parquet")
        staged.parent.mkdir(parents=True, exist_ok=True)
        rows = pa.table({"booking_date": [BOOKING_DATE] * 3, "id": [1, 2, 3], "amount": [10.0, 20.5, 7.25]})
        with staged.open("wb") as file:
            pq.write_table(rows, file)
        return str(staged)

    staged_file = create_table_and_stage_file()

    # [START howto_operator_iceberg_write]
    write_day = IcebergWriteOperator(
        task_id="write_day",
        table_name=TABLE_NAME,
        source=f"{STAGING}/booking_date={BOOKING_DATE}/*.parquet",
        mode="overwrite",
        overwrite_filter=f"booking_date = '{BOOKING_DATE}'",
        extra_columns={"_batch_id": "{{ run_id }}"},
        iceberg_conn_id=ICEBERG_CONN_ID,
    )
    # [END howto_operator_iceberg_write]

    @task
    def check_snapshot(result: dict) -> None:
        snapshot = IcebergHook(ICEBERG_CONN_ID).load_table(TABLE_NAME).current_snapshot()
        if result["rows_written"] != 3 or snapshot is None or snapshot.snapshot_id != result["snapshot_id"]:
            raise ValueError(f"Unexpected write result {result!r} for snapshot {snapshot!r}")

    @task(trigger_rule="all_done")
    def drop_table() -> None:
        IcebergHook(ICEBERG_CONN_ID).catalog.purge_table(TABLE_NAME)

    staged_file >> write_day
    check_snapshot(write_day.output) >> drop_table()


from tests_common.test_utils.watcher import watcher  # noqa: E402

# This test needs watcher in order to properly mark success/failure
# when "tearDown" task with trigger rule is part of the DAG
list(dag.tasks) >> watcher()

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)

#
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

import time
from datetime import UTC, datetime

from airflow import DAG
from airflow.providers.common.compat.sdk import BaseOperator
from airflow.providers.common.io.transfer_stats import (
    XCOM_KEY,
    TransferCounts,
    TransferStats,
    build_lineage,
    build_transfer_stats,
    load_streams,
    publish_transfer_stats,
)

try:
    from airflow.sdk import TriggerRule, task
except ImportError:
    # Airflow 2 path
    from airflow.decorators import task  # type: ignore[attr-defined,no-redef]
    from airflow.utils.trigger_rule import TriggerRule  # type: ignore[no-redef]

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import ObjectStoragePath
else:
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]

DAG_ID = "example_transfer_stats"

WORK_DIR = ObjectStoragePath(f"file:///tmp/{DAG_ID}")
SRC = WORK_DIR / "in" / "orders.csv"
DST = WORK_DIR / "out" / "orders.csv"


# [START howto_transfer_stats_operator]
class CsvCopyOperator(BaseOperator):
    """Copy a CSV file and report what was moved."""

    def __init__(self, *, src: ObjectStoragePath, dst: ObjectStoragePath, **kwargs):
        super().__init__(**kwargs)
        self.src = src
        self.dst = dst
        self.stats: TransferStats | None = None

    def execute(self, context):
        started = datetime.now(UTC)
        start = time.monotonic()
        data = self.src.read_bytes()
        self.dst.parent.mkdir(parents=True, exist_ok=True)
        self.dst.write_bytes(data)
        rows = max(data.count(b"\n") - 1, 0)
        counts: TransferCounts = {
            "rows_read": rows,
            "rows_written": rows,
            "bytes_read": len(data),
            "bytes_written": len(data),
            "files_read": 1,
            "files_written": 1,
        }
        self.stats = build_transfer_stats(
            counts,
            status="success",
            stream="orders",
            source_uri=str(self.src),
            destination_uri=str(self.dst),
            started_at=started.isoformat(),
            ended_at=datetime.now(UTC).isoformat(),
            duration_s=time.monotonic() - start,
        )
        publish_transfer_stats(context, [self.stats])

    def get_openlineage_facets_on_complete(self, task_instance):
        from airflow.providers.common.compat.openlineage.facet import Dataset

        return build_lineage(
            self.stats,
            [Dataset(namespace="file", name=self.src.path)],
            [Dataset(namespace="file", name=self.dst.path)],
        )


# [END howto_transfer_stats_operator]


@task
def create_source_file():
    SRC.parent.mkdir(parents=True, exist_ok=True)
    SRC.write_text("order_id,amount\n1,10.50\n2,3.20\n3,7.00\n")


# [START howto_transfer_stats_read]
@task
def check_rows_written(ti=None):
    (stats,) = load_streams(ti.xcom_pull(task_ids="copy_orders", key=XCOM_KEY))
    if stats.rows_written != 3:
        raise ValueError(f"Expected 3 rows, the transfer reported {stats.rows_written}")


# [END howto_transfer_stats_read]


@task(trigger_rule=TriggerRule.ALL_DONE)
def remove_work_dir():
    WORK_DIR.rmdir(recursive=True)


with DAG(
    dag_id=DAG_ID,
    schedule="@once",
    start_date=datetime(2021, 1, 1),
    tags=["example"],
    catchup=False,
) as dag:
    copy_orders = CsvCopyOperator(task_id="copy_orders", src=SRC, dst=DST)

    create_source_file() >> copy_orders >> check_rows_written() >> remove_work_dir()

    from tests_common.test_utils.watcher import watcher

    list(dag.tasks) >> watcher()


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example Dag with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)

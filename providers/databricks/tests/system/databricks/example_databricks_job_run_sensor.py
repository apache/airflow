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
"""Example Dag for waiting on a Databricks job run and on one task inside it."""

from __future__ import annotations

import os
from datetime import datetime

from airflow.providers.common.compat.sdk import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.databricks.sensors.databricks import DatabricksJobRunSensor

DAG_ID = "example_databricks_job_run_sensor"
NOTEBOOK_PATH = os.environ.get("NOTEBOOK_PATH", "/Shared/test")

with DAG(
    dag_id=DAG_ID,
    schedule="@daily",
    start_date=datetime(2021, 1, 1),
    tags=["example"],
    catchup=False,
) as dag:
    submit_run = DatabricksSubmitRunOperator(
        task_id="submit_run",
        tasks=[
            {"task_key": "ingest", "notebook_task": {"notebook_path": NOTEBOOK_PATH}},
            {
                "task_key": "transform",
                "depends_on": [{"task_key": "ingest"}],
                "notebook_task": {"notebook_path": NOTEBOOK_PATH},
            },
        ],
        wait_for_termination=False,
    )

    # [START howto_sensor_databricks_job_run_task]
    wait_for_ingest = DatabricksJobRunSensor(
        task_id="wait_for_ingest",
        run_id=submit_run.output["run_id"],
        databricks_task_key="ingest",
        mode="reschedule",
        timeout=60 * 60,
    )
    # [END howto_sensor_databricks_job_run_task]

    # [START howto_sensor_databricks_job_run]
    wait_for_run = DatabricksJobRunSensor(
        task_id="wait_for_run",
        run_id=submit_run.output["run_id"],
        mode="reschedule",
        timeout=60 * 60,
    )
    # [END howto_sensor_databricks_job_run]

    from tests_common.test_utils.watcher import watcher

    list(dag.tasks) >> watcher()

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

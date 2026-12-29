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

"""Example Dag demonstrating Delta table version sensors.

Requires a Delta table main.default.customers with version 50 or newer
and access to a Databricks SQL warehouse.
"""

from __future__ import annotations

import os
from datetime import datetime

from airflow.providers.common.compat.sdk import DAG
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator
from airflow.providers.databricks.sensors.databricks_delta_table import (
    DatabricksDeltaTableVersionSensor,
)

DAG_ID = "example_databricks_delta_sensor"
SQL_WAREHOUSE_NAME = os.environ.get("DATABRICKS_SQL_WAREHOUSE_NAME", "My Warehouse")

with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["example"],
) as dag:
    # [START howto_delta_sensor_baseline]
    wait_for_updates = DatabricksDeltaTableVersionSensor(
        task_id="wait_for_table_updates",
        table_name="main.default.customers",
        sql_warehouse_name=SQL_WAREHOUSE_NAME,
        baseline_version=42,
        poke_interval=30,
        timeout=600,
    )
    # [END howto_delta_sensor_baseline]

    # [START howto_delta_sensor_target]
    wait_for_v50 = DatabricksDeltaTableVersionSensor(
        task_id="wait_for_v50",
        table_name="main.default.customers",
        sql_warehouse_name=SQL_WAREHOUSE_NAME,
        target_version=50,
        timeout=600,
        deferrable=True,
    )
    # [END howto_delta_sensor_target]

    # [START howto_delta_sensor_pinned_read]
    read_observed_version = DatabricksSqlOperator(
        task_id="read_observed_version",
        sql_endpoint_name=SQL_WAREHOUSE_NAME,
        sql=(
            "SELECT count(*) FROM main.default.customers VERSION AS OF "
            "{{ ti.xcom_pull(task_ids='wait_for_table_updates', "
            "key='delta_table_version')['version'] }}"
        ),
    )

    wait_for_updates >> read_observed_version
    # [END howto_delta_sensor_pinned_read]


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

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
Example DAG for Apache IoTDB.

This DAG creates a database and table, inserts sample rows, and queries them using the Table
model. It expects a connection named ``iotdb_default`` (or override ``iotdb_conn_id`` in the
tasks).
"""

from __future__ import annotations

import datetime
from textwrap import dedent

from airflow.providers.apache.iotdb.operators.iotdb import IoTDBOperator
from airflow.sdk import DAG

DAG_ID = "example_iotdb"

with DAG(
    dag_id=DAG_ID,
    start_date=datetime.datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["example"],
) as dag:
    # [START howto_operator_iotdb]
    create_database = IoTDBOperator(
        task_id="create_database",
        sql="CREATE DATABASE IF NOT EXISTS iotdb_example",
    )
    create_table = IoTDBOperator(
        task_id="create_table",
        sql=dedent(
            """
            CREATE TABLE IF NOT EXISTS iotdb_example.sensor_data (
                time TIMESTAMP TIME,
                site STRING TAG,
                device_id STRING TAG,
                temperature DOUBLE FIELD,
                status BOOLEAN FIELD
            )
            """
        ).strip(),
    )
    insert_data = IoTDBOperator(
        task_id="insert_data",
        sql=dedent(
            """
            INSERT INTO iotdb_example.sensor_data
                (time, site, device_id, temperature, status)
            VALUES
                ('2025-01-01T00:00:00', 'north', 'device_1', 21.5, true),
                ('2025-01-01T00:01:00', 'north', 'device_1', 22.0, true)
            """
        ).strip(),
    )
    query_data = IoTDBOperator(
        task_id="query_data",
        sql=dedent(
            """
            SELECT time, site, device_id, temperature, status
            FROM sensor_data
            ORDER BY time DESC
            LIMIT 10
            """
        ).strip(),
    )

    create_database >> create_table >> insert_data >> query_data
    # [END howto_operator_iotdb]

    from tests_common.test_utils.watcher import watcher

    list(dag.tasks) >> watcher()

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

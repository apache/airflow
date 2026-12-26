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

"""Example DAG demonstrating the usage of the PinotAdminHook and PinotDbApiHook."""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.providers.apache.pinot.hooks.pinot import PinotAdminHook, PinotDbApiHook

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import task
else:
    # Airflow 2 path
    from airflow.decorators import task  # type: ignore[attr-defined,no-redef]

with DAG(
    dag_id="example_pinot_hook",
    schedule=None,
    start_date=datetime(2021, 1, 1),  # Override to match your needs
    tags=["example"],
    catchup=False,
) as dag:
    # [START howto_operator_pinot_admin_hook]
    @task
    def pinot_admin():
        PinotAdminHook(conn_id="pinot_admin_default", cmd_path="pinot-admin.sh", pinot_admin_system_exit=True)

    # [END howto_operator_pinot_admin_hook]
    # [START howto_operator_pinot_dbapi_example]
    @task
    def pinot_dbi_api():
        hook = PinotDbApiHook(pinot_broker_conn_id="pinot_broker_default")
        return hook.get_records(
            "SELECT playerName, runs FROM baseballStats WHERE yearID = %(year)s LIMIT 10",
            parameters={"year": 2000},
        )

    # [END howto_operator_pinot_dbapi_example]

    pinot_admin()
    pinot_dbi_api()

from tests_common.test_utils.system_tests import get_test_run

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)

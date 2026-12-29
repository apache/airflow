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

from airflow.providers.amazon.aws.operators.rds import RdsResyncIntegrationOperator

from system.amazon.aws.utils import SystemTestContextBuilder
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import DAG
else:
    from airflow.models.dag import DAG  # type: ignore[no-redef,assignment]

sys_test_context_task = (
    SystemTestContextBuilder().add_variable("INTEGRATION_ARN").add_variable("SOURCE_TABLE").build()
)

with DAG(
    dag_id="example_rds_resync_integration",
    schedule="@once",
    start_date=datetime(2021, 1, 1),
    catchup=False,
) as dag:
    test_context = sys_test_context_task()
    integration_arn = test_context["INTEGRATION_ARN"]
    source_table = test_context["SOURCE_TABLE"]

    # [START howto_operator_rds_resync_integration]
    resync = RdsResyncIntegrationOperator(
        task_id="resync_table",
        integration_identifier=integration_arn,
        tables=[source_table],
    )
    # [END howto_operator_rds_resync_integration]


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)

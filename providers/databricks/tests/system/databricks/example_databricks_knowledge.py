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
"""Create or update a Databricks Unity Ontology knowledge page."""

from __future__ import annotations

import os
from datetime import datetime

from airflow.providers.common.compat.sdk import DAG
from airflow.providers.databricks.operators.knowledge import DatabricksCreateOrUpdatePageOperator

DOMAIN_ID = os.environ.get("KNOWLEDGE_DOMAIN_ID", "your-domain-id")
TABLE_NAME = os.environ.get("KNOWLEDGE_TABLE_NAME", "catalog.schema.net_revenue")

with DAG(
    dag_id="example_databricks_knowledge",
    schedule=None,
    start_date=datetime(2021, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["example"],
) as dag:
    # [START howto_operator_databricks_create_or_update_page]
    upsert_revenue_page = DatabricksCreateOrUpdatePageOperator(
        task_id="upsert_revenue_page",
        domain=DOMAIN_ID,
        display_name="Net Revenue",
        description="Recognized net revenue after returns and discounts.",
        body="## Definition\n\nNet revenue equals gross billed revenue minus returns and discounts.",
        synonyms=["Net Sales", "NRR"],
        tables=[TABLE_NAME],
        asset_link_category="RELATED_ASSETS",
        publish=False,
        databricks_conn_id="databricks_default",
    )
    # [END howto_operator_databricks_create_or_update_page]

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

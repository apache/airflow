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

from airflow.providers.amazon.aws.hooks.glue_catalog import GlueCatalogHook
from airflow.providers.amazon.aws.operators.glue_catalog import GlueCreateTableOptimizerOperator
from airflow.providers.common.compat.sdk import DAG, task

from system.amazon.aws.utils import SystemTestContextBuilder

DAG_ID = "example_glue_table_optimizer"

sys_test_context_task = (
    SystemTestContextBuilder()
    .add_variable("CATALOG_ID")
    .add_variable("DATABASE_NAME")
    .add_variable("TABLE_NAME")
    .add_variable("ROLE_ARN")
    .build()
)


@task
def delete_optimizer(catalog_id: str, database_name: str, table_name: str):
    GlueCatalogHook().get_conn().delete_table_optimizer(
        CatalogId=catalog_id, DatabaseName=database_name, TableName=table_name, Type="compaction"
    )


with DAG(dag_id=DAG_ID, schedule=None, start_date=datetime(2024, 1, 1), catchup=False) as dag:
    test_context = sys_test_context_task()
    catalog_id = test_context["CATALOG_ID"]
    database_name = test_context["DATABASE_NAME"]
    table_name = test_context["TABLE_NAME"]
    role_arn = test_context["ROLE_ARN"]

    # [START howto_operator_glue_create_table_optimizer]
    create_optimizer = GlueCreateTableOptimizerOperator(
        task_id="create_optimizer",
        catalog_id=catalog_id,
        database_name=database_name,
        table_name=table_name,
        optimizer_type="compaction",
        table_optimizer_configuration={"roleArn": role_arn, "enabled": True},
        if_exists="fail",
    )
    # [END howto_operator_glue_create_table_optimizer]

    # Only delete an optimizer created by this run.
    create_optimizer >> delete_optimizer(catalog_id, database_name, table_name)

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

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
Test compaction on an empty Iceberg table in a temporary Glue database and S3 bucket.

Set ROLE_ARN to a Glue service role with access to the test table and bucket.
The test identity needs iam:PassRole, glue:CreateTableOptimizer, glue:UpdateTableOptimizer,
glue:GetTableOptimizer, glue:DeleteTableOptimizer and permission to create and remove the database, table, bucket
and Iceberg metadata.
"""

from __future__ import annotations

from contextlib import suppress
from datetime import datetime
from uuid import uuid4

from airflow.providers.amazon.aws.hooks.glue_catalog import GlueCatalogHook
from airflow.providers.amazon.aws.operators.glue_catalog import (
    GlueCatalogCreateDatabaseOperator,
    GlueCatalogCreateTableOptimizerOperator,
    GlueCatalogDeleteDatabaseOperator,
    GlueCatalogDeleteTableOperator,
    GlueCatalogUpdateTableOptimizerOperator,
)
from airflow.providers.amazon.aws.operators.s3 import S3CreateBucketOperator, S3DeleteBucketOperator
from airflow.providers.common.compat.sdk import DAG, TriggerRule, chain, task

from system.amazon.aws.utils import ENV_ID_KEY, SystemTestContextBuilder

DAG_ID = "example_glue_table_optimizer"
ROLE_ARN_KEY = "ROLE_ARN"
sys_test_context_task = SystemTestContextBuilder().add_variable(ROLE_ARN_KEY).build()


@task
def prepare_resources(env_id: str) -> dict[str, str]:
    # Keep ALL_DONE cleanup isolated even when two runs share an environment ID.
    suffix = f"{env_id}-{uuid4().hex[:12]}"
    return {
        "catalog_id": GlueCatalogHook().account_id,
        "database": f"optimizer_{suffix.replace('-', '_')}",
        "bucket": f"airflow-optimizer-{suffix}",
    }


@task
def create_iceberg_table(database_name: str, table_name: str, bucket_name: str):
    GlueCatalogHook().get_conn().create_table(
        DatabaseName=database_name,
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "int"}],
                "Location": f"s3://{bucket_name}/data/",
            },
        },
        OpenTableFormatInput={"IcebergInput": {"MetadataOperation": "CREATE", "Version": "2"}},
    )


@task
def verify_compaction_disabled(catalog_id: str, database_name: str, table_name: str):
    response = (
        GlueCatalogHook()
        .get_conn()
        .get_table_optimizer(
            CatalogId=catalog_id, DatabaseName=database_name, TableName=table_name, Type="compaction"
        )
    )
    if response["TableOptimizer"]["configuration"]["enabled"] is not False:
        raise ValueError("Glue did not disable compaction")


@task(trigger_rule=TriggerRule.ALL_DONE)
def delete_optimizer(catalog_id: str, database_name: str, table_name: str):
    client = GlueCatalogHook().get_conn()
    with suppress(client.exceptions.EntityNotFoundException):
        client.delete_table_optimizer(
            CatalogId=catalog_id, DatabaseName=database_name, TableName=table_name, Type="compaction"
        )


with DAG(dag_id=DAG_ID, schedule=None, start_date=datetime(2024, 1, 1), catchup=False) as dag:
    test_context = sys_test_context_task()
    resources = prepare_resources(test_context[ENV_ID_KEY])
    catalog_id = resources["catalog_id"]
    database_name = resources["database"]
    bucket_name = resources["bucket"]
    table_name = "events"
    role_arn = test_context[ROLE_ARN_KEY]

    create_bucket = S3CreateBucketOperator(task_id="create_bucket", bucket_name=bucket_name)
    create_database = GlueCatalogCreateDatabaseOperator(
        task_id="create_database", database_name=database_name
    )
    create_table = create_iceberg_table(database_name, table_name, bucket_name)

    # [START howto_operator_glue_create_table_optimizer]
    create_optimizer = GlueCatalogCreateTableOptimizerOperator(
        task_id="create_optimizer",
        catalog_id=catalog_id,
        database_name=database_name,
        table_name=table_name,
        optimizer_type="compaction",
        table_optimizer_configuration={"roleArn": role_arn, "enabled": True},
    )
    # [END howto_operator_glue_create_table_optimizer]

    # [START howto_operator_glue_update_table_optimizer]
    update_optimizer = GlueCatalogUpdateTableOptimizerOperator(
        task_id="update_optimizer",
        catalog_id=catalog_id,
        database_name=database_name,
        table_name=table_name,
        optimizer_type="compaction",
        table_optimizer_configuration={"roleArn": role_arn, "enabled": False},
    )
    # [END howto_operator_glue_update_table_optimizer]

    delete_table = GlueCatalogDeleteTableOperator(
        task_id="delete_table",
        database_name=database_name,
        table_name=table_name,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    delete_database = GlueCatalogDeleteDatabaseOperator(
        task_id="delete_database", database_name=database_name, trigger_rule=TriggerRule.ALL_DONE
    )
    delete_bucket = S3DeleteBucketOperator(
        task_id="delete_bucket", bucket_name=bucket_name, force_delete=True, trigger_rule=TriggerRule.ALL_DONE
    )

    chain(
        [create_bucket, create_database],
        create_table,
        create_optimizer,
        update_optimizer,
        verify_compaction_disabled(catalog_id, database_name, table_name),
        delete_optimizer(catalog_id, database_name, table_name),
        delete_table,
        [delete_database, delete_bucket],
    )

    from tests_common.test_utils.watcher import watcher

    list(dag.tasks) >> watcher()

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)

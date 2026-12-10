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

from airflow.providers.amazon.aws.hooks.athena import AthenaHook
from airflow.providers.amazon.aws.operators.athena import AthenaOperator

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import DAG, chain, task
else:
    # Airflow 2 path
    from airflow.decorators import task  # type: ignore[attr-defined,no-redef]
    from airflow.models.baseoperator import chain  # type: ignore[attr-defined,no-redef]
    from airflow.models.dag import DAG  # type: ignore[attr-defined,no-redef,assignment]

try:
    from airflow.sdk import TriggerRule
except ImportError:
    # Compatibility for Airflow < 3.1
    from airflow.utils.trigger_rule import TriggerRule  # type: ignore[no-redef,attr-defined]

from system.amazon.aws.utils import SystemTestContextBuilder

sys_test_context_task = SystemTestContextBuilder().build()

DAG_ID = "example_athena_engine_version"

QUERY = "SELECT * FROM (VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')) AS people (id, name) ORDER BY id"
EXPECTED_ROWS = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}, {"id": 3, "name": "Charlie"}]


@task.short_circuit
def supports_engine_version_and_arrow_reads() -> bool:
    model = AthenaHook().get_conn().meta.service_model
    return (
        "EngineVersion" in model.operation_model("StartQueryExecution").input_shape.members
        and "GetQueryResultStream" in model.operation_names
    )


@task
def create_workgroup(workgroup_name: str) -> str:
    AthenaHook().get_conn().create_work_group(
        Name=workgroup_name,
        Configuration={
            "EngineVersion": {"SelectedEngineVersion": "Athena engine version 3"},
            "ManagedQueryResultsConfiguration": {"Enabled": True},
            # A workgroup that enforces its configuration rejects queries on another engine version.
            "EnforceWorkGroupConfiguration": False,
        },
    )
    return workgroup_name


@task
def check_engine_version(query_execution_id: str):
    engine_version = AthenaHook().get_query_info(query_execution_id)["QueryExecution"]["EngineVersion"]
    if engine_version["EffectiveEngineVersion"] != "DuckDB":
        raise ValueError(f"The query ran on {engine_version['EffectiveEngineVersion']}, not on DuckDB")


# [START howto_athena_read_query_results_arrow]
@task
def read_results(query_execution_id: str) -> list[dict]:
    table = AthenaHook().get_query_results_arrow(query_execution_id)
    if table is None:
        raise ValueError(f"No results for query execution id {query_execution_id}")
    return table.to_pylist()


# [END howto_athena_read_query_results_arrow]


# [START howto_athena_read_query_results_arrow_reader]
@task
def count_rows(query_execution_id: str) -> int:
    with AthenaHook().get_query_results_arrow_reader(query_execution_id) as reader:
        if reader is None:
            raise ValueError(f"No results for query execution id {query_execution_id}")
        return sum(batch.num_rows for batch in reader)


# [END howto_athena_read_query_results_arrow_reader]


@task
def check_results(rows: list[dict], row_count: int):
    if rows != EXPECTED_ROWS or row_count != len(EXPECTED_ROWS):
        raise ValueError(f"Unexpected query results: {rows} ({row_count} rows read batch by batch)")


@task(trigger_rule=TriggerRule.ALL_DONE)
def delete_workgroup(workgroup_name: str | None):
    # The name is None when create_workgroup did not create the workgroup, for example because a
    # workgroup with that name already exists. That workgroup is not this test's to delete.
    if workgroup_name is None:
        return
    AthenaHook().get_conn().delete_work_group(WorkGroup=workgroup_name, RecursiveDeleteOption=True)


with DAG(
    dag_id=DAG_ID,
    schedule="@once",
    start_date=datetime(2021, 1, 1),
    catchup=False,
) as dag:
    test_context = sys_test_context_task()
    env_id = test_context["ENV_ID"]

    workgroup_name = f"{env_id}-engine-version"
    created_workgroup = create_workgroup(workgroup_name)

    # [START howto_operator_athena_engine_version]
    run_query = AthenaOperator(
        task_id="run_query",
        query=QUERY,
        workgroup=workgroup_name,
        engine_version="DuckDB",
        deferrable=False,
    )
    # [END howto_operator_athena_engine_version]
    run_query.sleep_time = 1

    rows = read_results(run_query.output)
    row_count = count_rows(run_query.output)

    chain(
        # TEST SETUP
        test_context,
        supports_engine_version_and_arrow_reads(),
        created_workgroup,
        # TEST BODY
        run_query,
        check_engine_version(run_query.output),
        [rows, row_count],
        check_results(rows, row_count),
        # TEST TEARDOWN
        delete_workgroup(created_workgroup),
    )

    from tests_common.test_utils.watcher import watcher

    # This test needs watcher in order to properly mark success/failure
    # when "tearDown" task with trigger rule is part of the Dag
    list(dag.tasks) >> watcher()

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example Dag with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)

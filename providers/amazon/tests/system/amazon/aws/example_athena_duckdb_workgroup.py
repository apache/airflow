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
from airflow.providers.amazon.aws.sensors.athena import AthenaSensor
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, AirflowSkipException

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

DAG_ID = "example_athena_duckdb_workgroup"

QUERY = "SELECT * FROM (VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')) AS people (id, name) ORDER BY id"


@task
def create_workgroup(workgroup_name: str) -> str:
    # Without a query result location, a DuckDB workgroup uses managed query results.
    AthenaHook().get_conn().create_work_group(
        Name=workgroup_name,
        Configuration={"EngineVersion": {"SelectedEngineVersion": "DuckDB"}},
    )
    return workgroup_name


@task
def check_engine_version(query_execution_id: str):
    engine_version = AthenaHook().get_query_info(query_execution_id)["QueryExecution"]["EngineVersion"]
    if engine_version["EffectiveEngineVersion"] != "DuckDB":
        raise ValueError(f"The query ran on {engine_version['EffectiveEngineVersion']}, not on DuckDB")


@task
def read_results(query_execution_id: str) -> list[list[str | None]]:
    pages = AthenaHook().get_query_results_paginator(query_execution_id=query_execution_id)
    if pages is None:
        raise ValueError(f"No results for query execution id {query_execution_id}")
    rows = pages.build_full_result()["ResultSet"]["Rows"]
    return [[column.get("VarCharValue") for column in row["Data"]] for row in rows]


@task
def check_results(rows: list[list[str | None]]):
    expected = [["id", "name"], ["1", "Alice"], ["2", "Bob"], ["3", "Charlie"]]
    if rows != expected:
        raise ValueError(f"Unexpected query results: {rows}")


@task
def read_results_arrow(query_execution_id: str) -> list[dict]:
    hook = AthenaHook()
    if "GetQueryResultStream" not in hook.get_conn().meta.service_model.operation_names:
        raise AirflowSkipException("The loaded Athena model does not support GetQueryResultStream.")
    try:
        table = hook.get_query_results_arrow(query_execution_id)
    except AirflowOptionalProviderFeatureException as e:
        raise AirflowSkipException(str(e)) from e
    if table is None:
        raise ValueError(f"No results for query execution id {query_execution_id}")
    return table.to_pylist()


@task
def check_arrow_results(rows: list[dict]):
    expected = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}, {"id": 3, "name": "Charlie"}]
    if rows != expected:
        raise ValueError(f"Unexpected query results: {rows}")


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

    workgroup_name = f"{env_id}-duckdb-workgroup"
    created_workgroup = create_workgroup(workgroup_name)

    # [START howto_operator_athena_duckdb_workgroup]
    run_query = AthenaOperator(
        task_id="run_query",
        query=QUERY,
        workgroup=workgroup_name,
    )
    # [END howto_operator_athena_duckdb_workgroup]
    run_query.sleep_time = 1

    await_query = AthenaSensor(
        task_id="await_query",
        query_execution_id=run_query.output,
    )

    rows = read_results(run_query.output)
    arrow_rows = read_results_arrow(run_query.output)

    chain(
        # TEST SETUP
        test_context,
        created_workgroup,
        # TEST BODY
        run_query,
        await_query,
        check_engine_version(run_query.output),
        rows,
        check_results(rows),
        arrow_rows,
        check_arrow_results(arrow_rows),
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

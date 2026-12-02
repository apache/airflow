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
"""Example Dags that call a known MCP tool with ``MCPToolOperator``, with no model choosing it."""

from __future__ import annotations

from airflow.providers.common.ai.operators.mcp import MCPToolOperator
from airflow.providers.common.compat.sdk import dag, task

# ---------------------------------------------------------------------------
# 1. Call a tool when an upstream task fails
# ---------------------------------------------------------------------------


# [START howto_operator_mcp_tool_basic]
@dag(schedule=None, tags=["example"])
def example_mcp_tool_on_failure():
    """File an issue through the tracker's MCP server when the load fails."""

    @task
    def load() -> None:
        print("Loading the warehouse...")

    load() >> MCPToolOperator(
        task_id="file_issue",
        mcp_conn_id="tracker_mcp",
        tool_name="create_issue",
        arguments={"team": "DATA", "title": "{{ dag.dag_id }} failed on {{ ds }}"},
        trigger_rule="one_failed",
        retries=0,
    )


# [END howto_operator_mcp_tool_basic]

example_mcp_tool_on_failure()


# ---------------------------------------------------------------------------
# 2. Shape the result with response_filter, using a minted token
# ---------------------------------------------------------------------------


# [START howto_operator_mcp_tool_response_filter]
def _mint_token() -> str:
    from airflow.providers.common.compat.sdk import BaseHook

    password = BaseHook.get_connection("warehouse_mcp_key").password
    if not password:
        raise ValueError("warehouse_mcp_key connection has no password set")
    return password


def _upstream_tables(result, ds) -> dict[str, object]:
    return {"date": ds, "upstream": result.structured_content["upstream"]}


@dag(schedule=None, tags=["example"])
def example_mcp_tool_response_filter():
    """Fetch a table's lineage through MCP, then hand it to the next task."""
    lineage = MCPToolOperator(
        task_id="fetch_lineage",
        mcp_conn_id="warehouse_mcp",
        tool_name="get_table_lineage",
        arguments={"table": "PROD.CORE.ORDERS"},
        token_provider=_mint_token,
        timeout=30,
        response_filter=_upstream_tables,
    )

    @task
    def report(lineage: dict) -> None:
        upstream = lineage["upstream"]
        print(f"On {lineage['date']}, ORDERS reads from {len(upstream)} tables: {', '.join(upstream)}")

    report(lineage.output)


# [END howto_operator_mcp_tool_response_filter]

example_mcp_tool_response_filter()

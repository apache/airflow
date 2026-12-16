 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Workflow graph context
======================

Use a read-only workflow snapshot to give an agent relationship evidence.
The Dag author supplies qualified node identifiers and directed edges from an
authorized data source. The toolset does not access the Airflow metadata
database, discover other Dags, or run recovery operations.

.. code-block:: python

    from airflow.providers.common.ai.operators.agent import AgentOperator
    from airflow.providers.common.ai.toolsets.workflow_graph import (
        WorkflowGraphToolset,
        WorkflowRelationship,
    )

    graph = WorkflowGraphToolset(
        nodes=["sales.extract", "asset:orders", "sales.transform"],
        relationships=[
            WorkflowRelationship("sales.extract", "asset:orders", "produces"),
            WorkflowRelationship("asset:orders", "sales.transform", "consumes"),
        ],
    )
    analyze = AgentOperator(
        task_id="analyze_dependencies",
        llm_conn_id="pydanticai_default",
        prompt="What depends on sales.extract?",
        system_prompt="Use retrieved relationship evidence; do not invent missing dependencies.",
        toolsets=[graph],
    )

The model selects a seed, direction and depth (0 to 10). The tool returns
nodes with distance from the seed and relationship evidence. Node and edge
limits bound the response; a truncated result is not a complete impact report.
Snapshots must be restricted to data the agent is authorized to receive.
The snapshot identity participates in durable replay so changed graph data
does not reuse an earlier tool result.

This is a graph-context retrieval primitive, not a semantic embedding index
or an automatic cross-Dag lineage collector.

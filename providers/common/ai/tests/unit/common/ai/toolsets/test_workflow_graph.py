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

from types import SimpleNamespace

import pytest
from pydantic_ai.exceptions import ModelRetry

from airflow.providers.common.ai.toolsets.workflow_graph import WorkflowGraphToolset, WorkflowRelationship


@pytest.fixture
def relationships():
    return [
        WorkflowRelationship("extract", "asset", "produces"),
        WorkflowRelationship("asset", "transform", "consumes"),
        WorkflowRelationship("transform", "extract", "historical"),
    ]


@pytest.fixture
def graph(relationships):
    return WorkflowGraphToolset(nodes=["extract", "asset", "transform", "unrelated"], relationships=relationships)


@pytest.mark.parametrize(
    ("direction", "depth", "expected"),
    [
        ("downstream", 1, ["extract", "asset"]),
        ("upstream", 1, ["extract", "transform"]),
        ("both", 1, ["extract", "asset", "transform"]),
        ("downstream", 0, ["extract"]),
        ("downstream", 10, ["extract", "asset", "transform"]),
    ],
)
def test_direction_and_depth(graph, direction, depth, expected):
    result = graph.retrieve("extract", direction, depth)
    assert [node["id"] for node in result["nodes"]] == expected
    assert result["truncated"] is False


@pytest.mark.parametrize(("max_nodes", "max_edges"), [(1, 10), (10, 1)])
def test_graph_limits(relationships, max_nodes, max_edges):
    graph = WorkflowGraphToolset(
        nodes=["extract", "asset", "transform"],
        relationships=relationships,
        max_nodes=max_nodes,
        max_edges=max_edges,
    )
    result = graph.retrieve("extract", "downstream", 10)
    assert result["truncated"] is True
    assert len(result["nodes"]) <= max_nodes
    assert len(result["relationships"]) <= max_edges


def test_snapshot_identity_is_order_independent(graph, relationships):
    reordered = WorkflowGraphToolset(
        nodes=["transform", "unrelated", "asset", "extract"], relationships=list(reversed(relationships))
    )
    assert graph.id == reordered.id
    changed = WorkflowGraphToolset(nodes=["extract", "asset"], relationships=relationships[:1])
    assert changed.id != graph.id


@pytest.mark.parametrize(
    "kwargs",
    [
        {"nodes": [], "relationships": []},
        {"nodes": [""], "relationships": []},
        {"nodes": ["a"], "relationships": [WorkflowRelationship("a", "b", "produces")]},
        {"nodes": ["a"], "relationships": [WorkflowRelationship("a", "a", "")]},
        {"nodes": ["a"], "relationships": [], "max_nodes": 0},
        {"nodes": ["a"], "relationships": [], "max_edges": 0},
    ],
)
def test_invalid_snapshot(kwargs):
    with pytest.raises(ValueError):
        WorkflowGraphToolset(**kwargs)


@pytest.mark.asyncio
async def test_tool_dispatch(graph):
    ctx = SimpleNamespace(max_retries=1)
    tools = await graph.get_tools(ctx)
    name = "retrieve_workflow_dependencies"
    args = {"node": "extract", "direction": "downstream", "depth": 1}
    result = await graph.execute_tool(name, args, ctx=ctx, tool=tools[name])
    assert result == graph.retrieve("extract", "downstream", 1)
    with pytest.raises(ModelRetry, match="Unknown workflow node"):
        await graph.execute_tool(name, {**args, "node": "missing"}, ctx=ctx, tool=tools[name])
    with pytest.raises(ValueError, match="Unknown tool"):
        await graph.execute_tool("unknown", args, ctx=ctx, tool=tools[name])


@pytest.mark.parametrize(("direction", "depth"), [("invalid", 1), ("both", 11)])
def test_invalid_query(graph, direction, depth):
    with pytest.raises(ValueError, match="Invalid graph"):
        graph.retrieve("extract", direction, depth)

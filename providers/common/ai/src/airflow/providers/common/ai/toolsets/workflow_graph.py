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
"""Bounded read-only retrieval of relationships from a workflow graph snapshot."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict, deque
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import Field, TypeAdapter
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import ToolDefinition
from pydantic_ai.toolsets.abstract import ToolsetTool
from pydantic_core import SchemaValidator
from typing_extensions import TypedDict

from airflow.providers.common.ai.utils.toolset_base import AirflowToolset

if TYPE_CHECKING:
    from pydantic_ai import RunContext


@dataclass(frozen=True, order=True)
class WorkflowRelationship:
    """A directed relationship from one qualified workflow identifier to another."""

    source: str
    target: str
    relationship: str


class DependencyArgs(TypedDict):
    """Arguments exposed to the model."""

    node: Annotated[str, Field(min_length=1, description="Exact qualified node identifier.")]
    direction: Literal["upstream", "downstream", "both"]
    depth: Annotated[int, Field(ge=0, le=10)]


_ARGS = TypeAdapter(DependencyArgs)


class WorkflowGraphToolset(AirflowToolset):
    """
    Retrieve a bounded subgraph from a Dag-author-supplied graph snapshot.

    Identifiers may represent tasks, Dags, assets or incident records. Edges
    point from a producer or upstream node to its consumer or downstream node.
    This tool does not query the metadata database or change task state.
    """

    def __init__(
        self,
        *,
        nodes: Sequence[str],
        relationships: Sequence[WorkflowRelationship],
        max_nodes: int = 100,
        max_edges: int = 200,
    ) -> None:
        if max_nodes < 1 or max_edges < 1:
            raise ValueError("Graph retrieval limits must be positive.")
        self._nodes = frozenset(nodes)
        if not self._nodes or any(not node for node in self._nodes):
            raise ValueError("Supply non-empty qualified node identifiers.")
        self._edges = tuple(sorted(set(relationships)))
        self._outgoing: dict[str, list[WorkflowRelationship]] = defaultdict(list)
        self._incoming: dict[str, list[WorkflowRelationship]] = defaultdict(list)
        for edge in self._edges:
            if edge.source not in self._nodes or edge.target not in self._nodes:
                raise ValueError("Every edge endpoint must occur in the node snapshot.")
            if not edge.relationship:
                raise ValueError("Every edge must have a relationship type.")
            self._outgoing[edge.source].append(edge)
            self._incoming[edge.target].append(edge)
        self.max_nodes = max_nodes
        self.max_edges = max_edges

    @property
    def id(self) -> str:
        # A changed snapshot must not replay results belonging to an older graph.
        payload = json.dumps(
            [sorted(self._nodes), [asdict(edge) for edge in self._edges], self.max_nodes, self.max_edges],
            sort_keys=True,
        )
        return "workflow-graph-" + hashlib.sha256(payload.encode()).hexdigest()

    def retrieve(
        self, node: str, direction: Literal["upstream", "downstream", "both"], depth: int
    ) -> dict[str, Any]:
        """Return nodes with their distance from the seed and bounded relationship evidence."""
        if node not in self._nodes:
            raise ValueError(f"Unknown workflow node: {node!r}")
        if direction not in ("upstream", "downstream", "both") or not 0 <= depth <= 10:
            raise ValueError("Invalid graph direction or depth.")
        distances = {node: 0}
        queue = deque([node])
        evidence: set[WorkflowRelationship] = set()
        truncated = False
        while queue:
            current = queue.popleft()
            if distances[current] >= depth:
                continue
            neighbors = []
            if direction in ("downstream", "both"):
                neighbors.extend((edge.target, edge) for edge in self._outgoing[current])
            if direction in ("upstream", "both"):
                neighbors.extend((edge.source, edge) for edge in self._incoming[current])
            for neighbor, edge in sorted(neighbors):
                if edge not in evidence and len(evidence) >= self.max_edges:
                    truncated = True
                    continue
                if neighbor not in distances:
                    if len(distances) >= self.max_nodes:
                        truncated = True
                        continue
                    distances[neighbor] = distances[current] + 1
                    queue.append(neighbor)
                evidence.add(edge)
        return {
            "seed": node,
            "nodes": [
                {"id": item, "distance": distance}
                for item, distance in sorted(distances.items(), key=lambda pair: (pair[1], pair[0]))
            ],
            "relationships": [asdict(edge) for edge in sorted(evidence)],
            "truncated": truncated,
        }

    async def get_tools(self, ctx: RunContext[Any]) -> dict[str, ToolsetTool[Any]]:
        name = "retrieve_workflow_dependencies"
        return {
            name: ToolsetTool(
                toolset=self,
                tool_def=ToolDefinition(
                    name=name,
                    description="Retrieve bounded upstream or downstream workflow relationship evidence.",
                    parameters_json_schema=_ARGS.json_schema(),
                ),
                max_retries=ctx.max_retries,
                args_validator=SchemaValidator(_ARGS.core_schema),
            )
        }

    async def execute_tool(
        self, name: str, tool_args: dict[str, Any], *, ctx: RunContext[Any], tool: ToolsetTool[Any]
    ) -> dict[str, Any]:
        if name != "retrieve_workflow_dependencies":
            raise ValueError(f"Unknown tool: {name!r}")
        try:
            return self.retrieve(tool_args["node"], tool_args["direction"], tool_args["depth"])
        except ValueError as exc:
            raise ModelRetry(str(exc)) from exc

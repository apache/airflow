/*!
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
import { useToken } from "@chakra-ui/react";
import { Background, Controls, MiniMap, ReactFlow, type Node as ReactFlowNode } from "@xyflow/react";
import "@xyflow/react/dist/style.css";

import type { BaseGraphResponse } from "openapi/requests/types.gen";

import { ErrorAlert } from "src/components/ErrorAlert";
import type { Direction } from "src/components/Graph/DirectionDropdown";
import { DownloadButton } from "src/components/Graph/DownloadButton";
import { edgeTypes, nodeTypes } from "src/components/Graph/graphTypes";
import { getGatePathEdgeIdsForSelection, type CustomNodeProps } from "src/components/Graph/reactflowUtils";
import { useGraphLayout } from "src/components/Graph/useGraphLayout";

import { useColorMode } from "src/context/colorMode";
import { getReactFlowThemeStyle } from "src/theme";

type AssetDependencyGraphProps = {
  readonly dependencyType?: "data" | "scheduling";
  readonly direction: Direction;
  readonly downloadName: string;
  readonly error?: unknown;
  readonly graphData?: BaseGraphResponse;
  readonly selectedNodeIds: ReadonlyArray<string>;
};

export const AssetDependencyGraph = ({
  dependencyType = "scheduling",
  direction,
  downloadName,
  error,
  graphData,
  selectedNodeIds,
}: AssetDependencyGraphProps) => {
  const { colorMode = "light" } = useColorMode();

  const { data: layoutData, error: layoutError } = useGraphLayout({
    direction,
    edges: graphData?.edges ?? [],
    nodes: graphData?.nodes ?? [],
    openGroupIds: [],
  });

  const [selectedDarkColor, selectedLightColor] = useToken("colors", ["bg.muted", "bg.emphasized"]);
  const combinedError = error ?? layoutError;

  if (combinedError) {
    return <ErrorAlert error={combinedError} />;
  }

  if (!graphData || !layoutData) {
    return undefined;
  }

  const nodeIdSet = new Set(selectedNodeIds);
  const selectedColor = colorMode === "dark" ? selectedDarkColor : selectedLightColor;

  const isNodeSelected = (nodeId: string) => nodeIdSet.has(nodeId);

  const nodes = layoutData.nodes.map((node) =>
    isNodeSelected(node.id) ? { ...node, data: { ...node.data, isSelected: true } } : node,
  );

  const gatePathEdgeIds = getGatePathEdgeIdsForSelection(layoutData.nodes, layoutData.edges, isNodeSelected);

  const edges = layoutData.edges.map((edge) => ({
    ...edge,
    data: {
      ...edge.data,
      rest: {
        ...edge.data?.rest,
        edgeType: dependencyType,
        isSelected: nodeIdSet.has(edge.source) || nodeIdSet.has(edge.target) || gatePathEdgeIds.has(edge.id),
      },
    },
  }));

  return (
    <ReactFlow
      defaultEdgeOptions={{ zIndex: 1 }}
      edges={edges}
      edgeTypes={edgeTypes}
      fitView
      forceColorMode={colorMode}
      maxZoom={1.5}
      minZoom={0.25}
      nodes={nodes}
      nodesDraggable={false}
      nodeTypes={nodeTypes}
      onlyRenderVisibleElements
      style={getReactFlowThemeStyle(colorMode)}
    >
      <Background />
      <Controls showInteractive={false}>
        <DownloadButton name={downloadName} />
      </Controls>
      <MiniMap
        nodeStrokeColor={(node: ReactFlowNode<CustomNodeProps>) =>
          node.data.isSelected && selectedColor !== undefined ? selectedColor : ""
        }
        nodeStrokeWidth={15}
        pannable
        zoomable
      />
    </ReactFlow>
  );
};

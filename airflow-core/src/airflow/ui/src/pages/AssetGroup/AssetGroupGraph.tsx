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

import { useDependenciesServiceGetAssetGroupDependencies } from "openapi/queries";

import { ErrorAlert } from "src/components/ErrorAlert";
import { DownloadButton } from "src/components/Graph/DownloadButton";
import { edgeTypes, nodeTypes } from "src/components/Graph/graphTypes";
import { getGatePathEdgeIdsForSelection, type CustomNodeProps } from "src/components/Graph/reactflowUtils";
import { useGraphLayout } from "src/components/Graph/useGraphLayout";

import { useColorMode } from "src/context/colorMode";
import { useDefaultGraphDirection } from "src/hooks/useUserSettings";
import { getReactFlowThemeStyle } from "src/theme";

type AssetGroupGraphProps = {
  readonly groupName: string;
};

export const AssetGroupGraph = ({ groupName }: AssetGroupGraphProps) => {
  const { colorMode = "light" } = useColorMode();

  const { data: graphData, error: graphError } = useDependenciesServiceGetAssetGroupDependencies({
    group: groupName,
  });

  const [direction] = useDefaultGraphDirection();

  const { data: layoutData, error: layoutError } = useGraphLayout({
    direction,
    edges: graphData?.edges ?? [],
    nodes: graphData?.nodes ?? [],
    openGroupIds: [],
  });

  const [selectedDarkColor, selectedLightColor] = useToken("colors", ["bg.muted", "bg.emphasized"]);
  const error = graphError ?? layoutError;

  if (error) {
    return <ErrorAlert error={error} />;
  }

  if (!graphData || !layoutData) {
    return undefined;
  }

  const nodeIdSet = new Set(graphData.asset_node_ids);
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
        edgeType: "scheduling",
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
        <DownloadButton name={groupName || "asset-group"} />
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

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
import { useParams } from "react-router-dom";
import { useLocalStorage } from "usehooks-ts";

import type { AssetResponse, BaseGraphResponse } from "openapi/requests/types.gen";

import type { Direction } from "src/components/Graph/DirectionDropdown";
import { DownloadButton } from "src/components/Graph/DownloadButton";
import { edgeTypes, nodeTypes } from "src/components/Graph/graphTypes";
import { getGatePathEdgeIdsForSelection, type CustomNodeProps } from "src/components/Graph/reactflowUtils";
import { useGraphLayout } from "src/components/Graph/useGraphLayout";

import { directionKey } from "src/constants/localStorage";
import { useColorMode } from "src/context/colorMode";
import { useDefaultGraphDirection } from "src/hooks/useUserSettings";
import { useDependencyGraph } from "src/queries/useDependencyGraph";
import { getReactFlowThemeStyle } from "src/theme";
import { useAutoRefresh } from "src/utils";

// A resumed watcher stays pending until a triggerer picks its trigger up, a few seconds later.
const hasPendingWatcher = (data?: BaseGraphResponse) =>
  data?.nodes.some((node) => node.type === "asset-watcher" && node.trigger_status === "pending") ?? false;

export const AssetGraph = ({
  asset,
  dependencyType = "scheduling",
}: {
  readonly asset?: AssetResponse;
  readonly dependencyType?: "data" | "scheduling";
}) => {
  const { assetId } = useParams();
  const { colorMode = "light" } = useColorMode();

  // Fetch graph data from backend - filtering is done server-side
  const refetchInterval = useAutoRefresh({});
  const { data: graphData = { edges: [], nodes: [] } } = useDependencyGraph(`asset:${assetId}`, {
    dependencyType,
    refetchInterval: (query) => hasPendingWatcher(query.state.data) && refetchInterval,
  });

  const [defaultDirection] = useDefaultGraphDirection();
  const [direction] = useLocalStorage<Direction>(directionKey(assetId ?? ""), defaultDirection);

  const { data: layoutData } = useGraphLayout({
    ...graphData,
    direction,
    openGroupIds: [],
  });

  const [selectedDarkColor, selectedLightColor] = useToken("colors", ["bg.muted", "bg.emphasized"]);

  const selectedColor = colorMode === "dark" ? selectedDarkColor : selectedLightColor;

  const isNodeSelected = (nodeId: string) => nodeId === `asset:${assetId}`;

  const nodes = layoutData?.nodes.map((node) =>
    isNodeSelected(node.id) ? { ...node, data: { ...node.data, isSelected: true } } : node,
  );

  const gatePathEdgeIds = layoutData
    ? getGatePathEdgeIdsForSelection(layoutData.nodes, layoutData.edges, isNodeSelected)
    : new Set<string>();

  const edges = (layoutData?.edges ?? []).map((edge) => ({
    ...edge,
    data: {
      ...edge.data,
      rest: {
        ...edge.data?.rest,
        edgeType: dependencyType,
        isSelected:
          `asset:${asset?.id}` === edge.source ||
          `asset:${asset?.id}` === edge.target ||
          gatePathEdgeIds.has(edge.id),
      },
    },
  }));

  return (
    <ReactFlow
      defaultEdgeOptions={{ zIndex: 1 }}
      edges={edges}
      edgeTypes={edgeTypes}
      // Fit view to selected task or the whole graph on render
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
        <DownloadButton name={asset?.name ?? asset?.uri ?? "asset"} />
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

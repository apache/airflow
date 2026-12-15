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
import { useEffect } from "react";

import { Box, Spinner, useToken } from "@chakra-ui/react";
import { Background, MiniMap, ReactFlow, type Node as ReactFlowNode } from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { useParams } from "react-router-dom";
import { useLocalStorage } from "usehooks-ts";

import { useDagRunServiceGetDagRun, useStructureServiceStructureData } from "openapi/queries";

import { MAPPED_PAGE_SIZE } from "src/layouts/Details/Grid/constants";
import { findGroupAncestorIds } from "src/layouts/Details/Grid/utils";
import { flattenGraphNodes } from "src/layouts/Details/Grid/utils.ts";

import type { Direction } from "src/components/Graph/DirectionDropdown";
import { edgeTypes, nodeTypes, opacityStyle } from "src/components/Graph/graphTypes";
import { getGatePathEdgeIdsForSelection, type CustomNodeProps } from "src/components/Graph/reactflowUtils";
import { useGraphLayout } from "src/components/Graph/useGraphLayout";

import { SHOW_ALL_DEPENDENCIES_KEY, directionKey } from "src/constants/localStorage";
import { useColorMode } from "src/context/colorMode";
import { useGroups } from "src/context/groups";
import { useClampMappedPages, useMappedExpansion } from "src/hooks/useMappedExpansion";
import useSelectedVersion from "src/hooks/useSelectedVersion";
import { useDefaultGraphDirection } from "src/hooks/useUserSettings";
import { useDependencyGraph } from "src/queries/useDependencyGraph";
import { useGridTiSummariesStream } from "src/queries/useGridTISummaries.ts";
import { useMappedTaskInstances } from "src/queries/useMappedTaskInstances";
import { getReactFlowThemeStyle } from "src/theme";

import { FitViewOnLayout } from "./components/FitViewOnLayout";
import { GraphControls } from "./components/GraphControls";
import { useAssetConditionStatus } from "./hooks/useAssetConditionStatus";
import { useFilteredNodesAndEdges } from "./hooks/useFilteredNodesAndEdges";
import { useGraphSearchParams } from "./hooks/useGraphSearchParams";
import { useGraphFilteredNodes } from "./useGraphFilteredNodes";
import { nodeColor } from "./utils/nodeColor";

// Hoisted to module scope so ReactFlow receives a stable reference and skips
// its internal shallow-equality check on every render.
const defaultEdgeOptions = { zIndex: 1 };

export const Graph = () => {
  const { colorMode = "light" } = useColorMode();
  const { dagId = "", groupId, runId = "", taskId } = useParams();

  const selectedVersion = useSelectedVersion();

  const { depth, filterRoot, graphFilters, hasActiveFilter, includeDownstream, includeUpstream } =
    useGraphSearchParams();

  // corresponds to the "bg", "bg.emphasized", "border.inverted" semantic tokens
  const [oddLight, oddDark, evenLight, evenDark, selectedDarkColor, selectedLightColor] = useToken("colors", [
    "bg",
    "fg",
    "bg.muted",
    "bg.emphasized",
    "bg.muted",
    "bg.emphasized",
  ]);

  const { allGroupIds, openGroupIds, setAllGroupIds } = useGroups();

  const [showAllDependencies] = useLocalStorage<boolean>(SHOW_ALL_DEPENDENCIES_KEY, false);
  const [defaultDirection] = useDefaultGraphDirection();
  const [direction] = useLocalStorage<Direction>(directionKey(dagId), defaultDirection);

  const selectedColor = colorMode === "dark" ? selectedDarkColor : selectedLightColor;
  const { data: graphData = { edges: [], nodes: [] } } = useStructureServiceStructureData(
    {
      dagId,
      depth,
      includeDownstream,
      includeUpstream,
      root: hasActiveFilter && filterRoot !== undefined ? filterRoot : undefined,
      versionNumber: selectedVersion,
    },
    undefined,
    { enabled: selectedVersion !== undefined },
  );

  useEffect(() => {
    const observedGroupIds = flattenGraphNodes(graphData.nodes).allGroupIds;

    if (
      observedGroupIds.length !== allGroupIds.length ||
      observedGroupIds.some((element, index) => allGroupIds[index] !== element)
    ) {
      setAllGroupIds(observedGroupIds);
    }
  }, [allGroupIds, graphData.nodes, setAllGroupIds]);

  const { data: dagDependencies = { edges: [], nodes: [] } } = useDependencyGraph(`dag:${dagId}`, {
    enabled: showAllDependencies,
  });

  const dagDepEdges = showAllDependencies ? dagDependencies.edges : [];
  const dagDepNodes = showAllDependencies ? dagDependencies.nodes : [];

  const layoutEdges = [...graphData.edges, ...dagDepEdges];
  const layoutNodes = dagDepNodes.length
    ? dagDepNodes.map((node) => (node.id === `dag:${dagId}` ? { ...node, children: graphData.nodes } : node))
    : graphData.nodes;
  const layoutOpenGroupIds = [...openGroupIds, ...(showAllDependencies ? [`dag:${dagId}`] : [])];

  const { data: dagRun } = useDagRunServiceGetDagRun({ dagId, dagRunId: runId }, undefined, {
    enabled: Boolean(runId),
  });

  // A mapped task lists a page of its map indexes in its node, so the node is sized for the page.
  const { expandedTaskIds, getPage } = useMappedExpansion();
  // Only tasks whose groups are open have a node to list them in.
  const shownTaskIds = expandedTaskIds.filter((id) =>
    findGroupAncestorIds(graphData.nodes, id).every((ancestorId) => openGroupIds.includes(ancestorId)),
  );
  const mappedResults = useMappedTaskInstances({
    dagId,
    requests: runId
      ? shownTaskIds.map((id) => ({ page: getPage(id), runId, runState: dagRun?.state, taskId: id }))
      : [],
  });

  useClampMappedPages(mappedResults);
  // One more row for the pager when the map indexes span more than one page. A task with no map
  // indexes lists nothing, so its node keeps its usual size.
  const mappedRowCounts = Object.fromEntries(
    mappedResults
      .filter((result) => result.data?.total_entries !== 0)
      .map((result) => [
        result.taskId,
        (result.data?.task_instances.length ?? 0) +
          ((result.data?.total_entries ?? 0) > MAPPED_PAGE_SIZE ? 1 : 0),
      ]),
  );

  const { data, isPending } = useGraphLayout({
    direction,
    edges: layoutEdges,
    mappedRowCounts,
    nodes: layoutNodes,
    openGroupIds: layoutOpenGroupIds,
    versionNumber: selectedVersion,
  });

  const { summariesByRunId } = useGridTiSummariesStream({
    dagId,
    runIds: runId ? [runId] : [],
    states: dagRun ? [dagRun.state] : undefined,
  });
  const gridTISummaries = runId ? summariesByRunId.get(runId) : undefined;

  const assetConditionStatus = useAssetConditionStatus({
    dagId,
    dagRun,
    edges: dagDepEdges,
    nodes: dagDepNodes,
    runId,
  });

  const isNodeSelected = (nodeId: string) =>
    nodeId === taskId || nodeId === groupId || nodeId === `dag:${dagId}`;

  // Add task instances to the node data but without having to recalculate how the graph is laid out
  const nodesWithTI = data?.nodes.map((node) => {
    const taskInstance = gridTISummaries?.task_instances.find((instance) => instance.task_id === node.id);

    return {
      ...node,
      ...(assetConditionStatus?.fadedNodeIds.has(node.id) ? { style: opacityStyle(false, true) } : {}),
      data: {
        ...node.data,
        conditionStatus: assetConditionStatus?.conditions.get(node.id),
        isSelected: isNodeSelected(node.id),
        mappedInstances: mappedResults.find((result) => result.taskId === node.id)?.data?.task_instances,
        mappedTotal:
          mappedResults.find((result) => result.taskId === node.id)?.data?.total_entries ?? undefined,
        queuedEventTimestamp: assetConditionStatus?.queuedEvents.get(node.id),
        taskInstance,
      },
    };
  });

  const baseFilteredNodes = useGraphFilteredNodes(nodesWithTI, graphFilters);

  const { edges: filteredEdges, nodes } = useFilteredNodesAndEdges({
    baseFilteredNodes,
    dagId,
    groupId,
    layoutEdges: data?.edges ?? [],
    taskId,
  });

  // The Dag is always selected on its own graph, which would light up every input of its
  // conditions. Once their status is known, the used edges show that path instead; a run the
  // conditions didn't trigger used none of them.
  const isRunNotAssetTriggered = dagRun !== undefined && dagRun.run_type !== "asset_triggered";
  const isGatePathSelected = (nodeId: string) =>
    assetConditionStatus === undefined && !isRunNotAssetTriggered
      ? isNodeSelected(nodeId)
      : nodeId !== `dag:${dagId}` && isNodeSelected(nodeId);
  const gatePathEdgeIds = data
    ? getGatePathEdgeIdsForSelection(data.nodes, data.edges, isGatePathSelected)
    : new Set<string>();
  const usedEdgeIds = assetConditionStatus?.usedEdgeIds;
  const fadedEdgeIds = assetConditionStatus?.fadedEdgeIds;
  const edges =
    gatePathEdgeIds.size > 0 || (usedEdgeIds?.size ?? 0) > 0
      ? filteredEdges.map((edge) => {
          const isSelected = gatePathEdgeIds.has(edge.id);
          const isUsed = usedEdgeIds?.has(edge.id) ?? false;
          const isFaded = fadedEdgeIds?.has(edge.id) ?? false;

          return isSelected || isUsed || isFaded
            ? {
                ...edge,
                data: {
                  ...edge.data,
                  rest: {
                    ...edge.data?.rest,
                    isFaded,
                    isSelected: isSelected || edge.data?.rest.isSelected,
                    isUsed,
                  },
                },
              }
            : edge;
        })
      : filteredEdges;

  const selectedNodeId = taskId ?? groupId;

  return (
    <Box height="100%" position="relative" width="100%">
      {isPending ? (
        <Box
          alignItems="center"
          display="flex"
          height="100%"
          justifyContent="center"
          left={0}
          position="absolute"
          top={0}
          width="100%"
          zIndex={10}
        >
          <Spinner color="brand.solid" size="xl" />
        </Box>
      ) : undefined}
      <ReactFlow
        defaultEdgeOptions={defaultEdgeOptions}
        edges={edges}
        edgesFocusable={false}
        edgeTypes={edgeTypes}
        forceColorMode={colorMode}
        maxZoom={1.5}
        minZoom={0.01}
        nodes={nodes}
        nodesConnectable={false}
        nodesDraggable={false}
        nodesFocusable={false}
        nodeTypes={nodeTypes}
        onlyRenderVisibleElements
        style={getReactFlowThemeStyle(colorMode)}
      >
        <Background />
        {/* Fit the viewport after each new ELK layout instead of using the
            fitView prop, which re-fires on every re-mount even when nodes are
            served from the React Query cache. */}
        <FitViewOnLayout layoutData={data} />
        <GraphControls dagId={dagId} selectedNodeId={selectedNodeId} />
        {/* Hide the MiniMap for large graphs — it processes all nodes even when
            onlyRenderVisibleElements is set, adding meaningful paint cost with
            little benefit at 500+ nodes where the map is a near-solid blob. */}
        {data !== undefined && data.nodes.length <= 500 ? (
          <MiniMap
            nodeColor={(node: ReactFlowNode<CustomNodeProps>) =>
              nodeColor(
                node,
                colorMode === "dark" ? evenDark : evenLight,
                colorMode === "dark" ? oddDark : oddLight,
              )
            }
            nodeStrokeColor={(node: ReactFlowNode<CustomNodeProps>) =>
              node.data.isSelected && selectedColor !== undefined ? selectedColor : ""
            }
            nodeStrokeWidth={15}
            pannable
            style={{ height: 150, width: 200 }}
            zoomable
          />
        ) : undefined}
      </ReactFlow>
    </Box>
  );
};

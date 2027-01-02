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
import type { MouseEvent } from "react";

import { Box, type BoxProps } from "@chakra-ui/react";
import type { VirtualItem } from "@tanstack/react-virtual";
import { useParams } from "react-router-dom";

import type { GridRunsResponse, GridTISummaries } from "openapi/requests";
import type { LightGridTaskInstanceSummary, TaskInstanceResponse } from "openapi/requests/types.gen";

import { VersionIndicatorOptions } from "src/constants/showVersionIndicatorOptions";
import type { GridCell } from "src/context/gridSelection";

import { GridTI } from "./GridTI";
import { MappedGridTI } from "./MappedGridTI";
import { MappedGroupGridTI } from "./MappedGroupGridTI";
import { DagVersionIndicator } from "./VersionIndicator";
import { ROW_HEIGHT } from "./constants";
import { getCellKey } from "./useGridSelection";
import { getMappedCellKey, getMappedGroupState } from "./useMappedRows";
import { isMapRowListedFor, type GridTask } from "./utils";

type Props = {
  /** Task instances of the listed map index rows, by `getMappedCellKey`. */
  readonly mappedCells?: Map<string, TaskInstanceResponse>;
  readonly nodes: Array<GridTask>;
  readonly onCellClick?: (event: MouseEvent<HTMLAnchorElement>, cell: GridCell) => void;
  readonly run: GridRunsResponse;
  // Keys of the selected cells and of the cells inside the selected groups.
  readonly selectedCellKeys?: ReadonlySet<string>;
  readonly showVersionIndicatorMode?: VersionIndicatorOptions;
  readonly tiSummaries?: GridTISummaries;
  readonly virtualItems?: Array<VirtualItem>;
};

type CellBorderProps = Pick<BoxProps, "borderBottomWidth" | "borderColor" | "borderTopWidth">;

const taskInstanceCellBorderProps = (hideRowBorders: boolean, rowIndex: number): CellBorderProps =>
  hideRowBorders
    ? { borderBottomWidth: 0, borderTopWidth: 0 }
    : {
        borderBottomWidth: 1,
        borderColor: "border",
        borderTopWidth: rowIndex === 0 ? 1 : 0,
      };

export const TaskInstancesColumn = ({
  mappedCells,
  nodes,
  onCellClick,
  run,
  selectedCellKeys,
  showVersionIndicatorMode,
  tiSummaries,
  virtualItems,
}: Props) => {
  const { dagId = "", mapIndex: selectedMapIndex, runId } = useParams();
  const isSelected = runId === run.run_id;

  const itemsToRender =
    virtualItems ?? nodes.map((_, index) => ({ index, size: ROW_HEIGHT, start: index * ROW_HEIGHT }));

  const taskInstances = tiSummaries?.task_instances ?? [];
  const taskInstanceMap = new Map<string, LightGridTaskInstanceSummary>();

  for (const taskInstance of taskInstances) {
    taskInstanceMap.set(taskInstance.task_id, taskInstance);
  }

  const versionNumbers = new Set(
    taskInstances
      .map((taskInstance) => taskInstance.dag_version_number)
      .filter((versionNumber) => versionNumber !== null && versionNumber !== undefined),
  );
  const hasMixedVersions = versionNumbers.size > 1;

  const hideRowBorders = isSelected;

  return (
    <Box
      bg={isSelected ? "brand.emphasized" : undefined}
      data-run-id={run.run_id}
      data-selected={isSelected}
      position="relative"
      transition="background-color 0.2s"
      width="18px"
    >
      {itemsToRender.map((virtualItem, idx) => {
        const node = nodes[virtualItem.index];

        if (!node) {
          return undefined;
        }

        if (node.mapGroupLeafIds !== undefined && node.mapIndex !== undefined) {
          return (
            <Box
              {...taskInstanceCellBorderProps(hideRowBorders, virtualItem.index)}
              height={`${ROW_HEIGHT}px`}
              key={`${node.id}-${run.run_id}`}
              left={0}
              position="absolute"
              top={0}
              transform={`translateY(${virtualItem.start}px)`}
            >
              <MappedGroupGridTI
                rowId={node.id}
                runId={run.run_id}
                state={getMappedGroupState({
                  cells: mappedCells,
                  mapIndex: node.mapIndex,
                  runId: run.run_id,
                  taskIds: node.mapGroupLeafIds,
                })}
              />
            </Box>
          );
        }

        if (node.mapParent !== undefined && node.mapIndex !== undefined) {
          return (
            <Box
              {...taskInstanceCellBorderProps(hideRowBorders, virtualItem.index)}
              height={`${ROW_HEIGHT}px`}
              key={`${node.id}-${run.run_id}`}
              left={0}
              position="absolute"
              top={0}
              transform={`translateY(${virtualItem.start}px)`}
            >
              <MappedGridTI
                dagId={dagId}
                instance={mappedCells?.get(getMappedCellKey(run.run_id, node.mapParent, node.mapIndex))}
                mapIndex={node.mapIndex}
                rowId={node.id}
                runId={run.run_id}
                taskId={node.mapParent}
              />
            </Box>
          );
        }

        const taskInstance = taskInstanceMap.get(node.id);

        if (!taskInstance) {
          return (
            <Box
              {...taskInstanceCellBorderProps(hideRowBorders, virtualItem.index)}
              height={`${ROW_HEIGHT}px`}
              key={`${node.id}-${run.run_id}`}
              left={0}
              position="absolute"
              top={0}
              transform={`translateY(${virtualItem.start}px)`}
              width="18px"
            />
          );
        }

        let hasVersionChangeFlag = false;

        if (
          hasMixedVersions &&
          (showVersionIndicatorMode === VersionIndicatorOptions.DAG_VERSION ||
            showVersionIndicatorMode === VersionIndicatorOptions.ALL) &&
          idx > 0
        ) {
          const prevVirtualItem = itemsToRender[idx - 1];
          const prevNode = prevVirtualItem ? nodes[prevVirtualItem.index] : undefined;
          const prevTaskInstance = prevNode ? taskInstanceMap.get(prevNode.id) : undefined;

          hasVersionChangeFlag = Boolean(
            prevTaskInstance && prevTaskInstance.dag_version_number !== taskInstance.dag_version_number,
          );
        }

        return (
          <Box
            {...taskInstanceCellBorderProps(hideRowBorders, virtualItem.index)}
            height={`${ROW_HEIGHT}px`}
            key={node.id}
            left={0}
            position="absolute"
            top={0}
            transform={`translateY(${virtualItem.start}px)`}
          >
            {hasVersionChangeFlag && (
              <DagVersionIndicator
                dagVersionNumber={taskInstance.dag_version_number ?? undefined}
                orientation="horizontal"
              />
            )}
            <GridTI
              dagId={dagId}
              hasNote={taskInstance.has_note ?? false}
              hasSelectedMapRow={isMapRowListedFor(node, selectedMapIndex)}
              instance={taskInstance}
              isGroup={node.isGroup}
              isMapped={node.is_mapped}
              isMultiSelected={
                selectedCellKeys === undefined || selectedCellKeys.size === 0
                  ? undefined
                  : selectedCellKeys.has(getCellKey(run.run_id, node.id))
              }
              label={node.label}
              loopMaxIterations={node.loop_max_iterations}
              onClick={(event) => onCellClick?.(event, { runId: run.run_id, taskId: node.id })}
              runId={run.run_id}
              taskId={node.id}
            />
          </Box>
        );
      })}
    </Box>
  );
};

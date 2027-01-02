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
import type { GridNodeResponse, GridTISummaries, NodeResponse } from "openapi/requests/types.gen";

import { MAPPED_PAGE_SIZE, TASK_NAME_COLUMN_MAX_WIDTH_PX, TASK_NAME_COLUMN_MIN_WIDTH_PX } from "./constants";

export type GridTask = {
  depth: number;
  isGroup?: boolean;
  /** An expanded mapped task: its map index rows follow it. */
  isMappedOpen?: boolean;
  isOpen?: boolean;
  /**
   * On the row of a map index of an expanded mapped task group, and on the rows of the task groups
   * inside it: the tasks whose instances at that map index the row sums up.
   */
  mapGroupLeafIds?: Array<string>;
  /** On a map index row: the index, and the mapped task it belongs to. */
  mapIndex?: number;
  mapPage?: number;
  mapPageCount?: number;
  mapParent?: string;
  /** On a row listed under a map index of a mapped task group: the id of the node it repeats. */
  mapSourceId?: string;
} & GridNodeResponse;

/** The task ids inside each task group, at any depth, in structure order. */
export const collectGroupLeafIds = (nodes: Array<GridNodeResponse> | undefined) => {
  const leafIds = new Map<string, Array<string>>();

  const visit = (node: GridNodeResponse): Array<string> => {
    if (!node.children) {
      return [node.id];
    }

    const ids = node.children.flatMap(visit);

    leafIds.set(node.id, ids);

    return ids;
  };

  nodes?.forEach(visit);

  return leafIds;
};

/** The expanded mapped task hands its selection to the row of the selected map index while that row is listed. */
export const isMapRowListedFor = (node: GridTask, mapIndex: string | undefined) =>
  node.isMappedOpen === true &&
  mapIndex !== undefined &&
  Math.floor(Number(mapIndex) / MAPPED_PAGE_SIZE) === node.mapPage;

export const isTaskRowSelected = (
  node: GridTask,
  { groupId, mapIndex, taskId }: { groupId?: string; mapIndex?: string; taskId?: string },
) =>
  node.mapParent === undefined
    ? (node.id === taskId && !isMapRowListedFor(node, mapIndex)) || node.id === groupId
    : node.mapParent === taskId && String(node.mapIndex) === mapIndex;

/**
 * Chakra `rem` is typically 16px. Must match TaskNames `indent(depth)`:
 * `(depth * 0.75 + 0.5)rem`.
 */
const ROOT_FONT_SIZE_PX = 16;

const indentRem = (depth: number) => depth * 0.75 + 0.5;

/**
 * Approximate rendered width for the task-name column when the Gantt is shown.
 * Task rows use absolute positioning, so the parent needs an explicit width.
 */
export const estimateTaskNameColumnWidthPx = (nodes: Array<GridTask>): number => {
  let max = TASK_NAME_COLUMN_MIN_WIDTH_PX;

  for (const node of nodes) {
    const indentPx = indentRem(node.depth) * ROOT_FONT_SIZE_PX;
    // TaskNames uses fontSize="sm" (~14px); average glyph width ~8px for mixed labels.
    const labelChars =
      node.label.length +
      (node.is_mapped ? 6 : 0) +
      (node.setup_teardown_type === "setup" || node.setup_teardown_type === "teardown" ? 4 : 0);
    const textPx = labelChars * 8;
    const mappedPagerPx = node.mapPageCount !== undefined && node.mapPageCount > 1 ? 56 : 0;
    const groupChevronPx = node.isGroup === true || node.is_mapped === true ? 28 : 0;
    const paddingPx = 16;

    max = Math.max(max, Math.ceil(indentPx + textPx + groupChevronPx + mappedPagerPx + paddingPx));
  }

  return Math.min(max, TASK_NAME_COLUMN_MAX_WIDTH_PX);
};

export const flattenNodes = (
  nodes: Array<GridNodeResponse> | undefined,
  openGroupIds: Array<string>,
  depth: number = 0,
) => {
  let flatNodes: Array<GridTask> = [];
  let allGroupIds: Array<string> = [];

  nodes?.forEach((node) => {
    if (node.children) {
      const { children, ...rest } = node;

      flatNodes.push({ ...rest, depth, isGroup: true, isOpen: openGroupIds.includes(node.id) });
      allGroupIds.push(node.id);

      const { allGroupIds: childGroupIds, flatNodes: childNodes } = flattenNodes(
        children,
        openGroupIds,
        depth + 1,
      );

      flatNodes = [...flatNodes, ...(openGroupIds.includes(node.id) ? childNodes : [])];
      allGroupIds = [...allGroupIds, ...childGroupIds];
    } else {
      flatNodes.push({ ...node, depth });
    }
  });

  return { allGroupIds, flatNodes };
};

export const flattenGraphNodes = (
  nodes: Array<NodeResponse>,
): { allGroupIds: Array<string>; allMappedTaskIds: Array<string>; allOperators: Array<string> } => {
  let allGroupIds: Array<string> = [];
  let allMappedTaskIds: Array<string> = [];
  const operators = new Set<string>();

  nodes.forEach((node) => {
    if (node.operator !== undefined && node.operator !== null) {
      operators.add(node.operator);
    }
    if (node.children) {
      allGroupIds.push(node.id);

      const {
        allGroupIds: childGroupIds,
        allMappedTaskIds: childMappedTaskIds,
        allOperators: childOperators,
      } = flattenGraphNodes(node.children);

      allGroupIds = [...allGroupIds, ...childGroupIds];
      allMappedTaskIds = [...allMappedTaskIds, ...childMappedTaskIds];
      childOperators.forEach((operator) => operators.add(operator));
    } else if (node.is_mapped === true) {
      allMappedTaskIds.push(node.id);
    }
  });

  return { allGroupIds, allMappedTaskIds, allOperators: [...operators].sort() };
};

/** The ids of the task groups enclosing a node, outermost first; empty when it is not in the structure. */
/**
 * Mapped tasks that no loaded run has expanded yet, e.g. ones waiting on an upstream result.
 * They have nothing to list, so their expand toggle is hidden. A task no run reports is left out
 * rather than guessed at.
 */
export const findUnexpandedMappedTaskIds = (summaries: Iterable<GridTISummaries>): Set<string> => {
  const mappedSummaries = [...summaries]
    .flatMap((summary) => summary.task_instances)
    .filter((taskInstance) => taskInstance.mapped_count !== null && taskInstance.mapped_count !== undefined);
  const expanded = new Set(
    mappedSummaries
      .filter((taskInstance) => (taskInstance.mapped_count ?? 0) > 0)
      .map((taskInstance) => taskInstance.task_id),
  );

  return new Set(
    mappedSummaries.map((taskInstance) => taskInstance.task_id).filter((taskId) => !expanded.has(taskId)),
  );
};

export const findGroupAncestorIds = (nodes: Array<NodeResponse>, nodeId: string): Array<string> => {
  for (const node of nodes) {
    if (node.id === nodeId) {
      return [];
    }
    if (node.children) {
      const inner = findGroupAncestorIds(node.children, nodeId);

      if (inner.length > 0 || node.children.some((child) => child.id === nodeId)) {
        return [node.id, ...inner];
      }
    }
  }

  return [];
};

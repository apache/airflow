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
import { useMemo } from "react";

import type {
  DagRunState,
  GridNodeResponse,
  TaskInstanceResponse,
  TaskInstanceState,
} from "openapi/requests/types.gen";

import { useClampMappedPages, useMappedExpansion } from "src/hooks/useMappedExpansion";
import { useMappedTaskInstances, type MappedPageResult } from "src/queries/useMappedTaskInstances";
import { STATE_PRIORITY } from "src/utils";

import { MAPPED_PAGE_SIZE } from "./constants";
import { collectGroupLeafIds, type GridTask } from "./utils";

export const getMappedCellKey = (runId: string, taskId: string, mapIndex: number) =>
  `${runId}|${taskId}|${mapIndex}`;

type BuildMappedRowsParams = {
  expandedTaskIds: Array<string>;
  flatNodes: Array<GridTask>;
  getPage: (taskId: string) => number;
  /** The tasks inside each task group; a mapped group listed here is shown by map index when open. */
  groupLeafIds?: Map<string, Array<string>>;
  /** The display label of a map index, when any run has rendered one. */
  renderedLabels: Map<string, string>;
  /** Map index count per mapped task: the most any listed run has. */
  totals: Map<string, number>;
};

const listedMapIndexes = (total: number, page: number) => {
  const first = page * MAPPED_PAGE_SIZE;

  return Array.from(
    { length: Math.max(0, Math.min(MAPPED_PAGE_SIZE, total - first)) },
    (_, offset) => first + offset,
  );
};

const mapIndexLabel = (mapIndex: number, label: string | undefined) =>
  // Leading with the index keeps rows apart when a long rendered label is truncated.
  [`[${mapIndex}]`, label].filter(Boolean).join(" ");

/** Map index count of a mapped task group: the most any of its tasks has. */
export const getMappedGroupTotal = (leafIds: Array<string>, totals: Map<string, number>) =>
  Math.max(0, ...leafIds.map((taskId) => totals.get(taskId) ?? 0));

const isOpenMappedGroup = (node: GridTask, groupLeafIds: Map<string, Array<string>> | undefined) =>
  node.isGroup === true &&
  node.is_mapped === true &&
  node.isOpen === true &&
  groupLeafIds?.has(node.id) === true;

/**
 * An open mapped task group, listed by map index: a row per map index of the current page, each
 * followed by the group's rows for that map index.
 */
const buildMappedGroupRows = ({
  descendants,
  getPage,
  groupLeafIds,
  node,
  renderedLabels,
  total,
}: {
  descendants: Array<GridTask>;
  getPage: (taskId: string) => number;
  groupLeafIds: Map<string, Array<string>>;
  node: GridTask;
  renderedLabels: Map<string, string>;
  total: number;
}): Array<GridTask> => {
  const page = getPage(node.id);
  const leafIds = groupLeafIds.get(node.id) ?? [];

  return [
    { ...node, isMappedOpen: true, mapPage: page, mapPageCount: Math.ceil(total / MAPPED_PAGE_SIZE) },
    ...listedMapIndexes(total, page).flatMap((mapIndex): Array<GridTask> => [
      {
        ...node,
        depth: node.depth + 1,
        id: `${node.id}::${mapIndex}`,
        is_mapped: false,
        isGroup: false,
        isMappedOpen: undefined,
        isOpen: undefined,
        // The group has no label of its own, so it takes the first one its tasks rendered.
        label: mapIndexLabel(
          mapIndex,
          leafIds.map((taskId) => renderedLabels.get(`${taskId}|${mapIndex}`)).find(Boolean),
        ),
        mapGroupLeafIds: leafIds,
        mapIndex,
        mapSourceId: node.id,
      },
      ...descendants.map((descendant): GridTask =>
        descendant.isGroup === true
          ? {
              ...descendant,
              depth: descendant.depth + 1,
              id: `${descendant.id}::${mapIndex}`,
              is_mapped: false,
              isGroup: false,
              mapGroupLeafIds: groupLeafIds.get(descendant.id) ?? [],
              mapIndex,
              mapSourceId: descendant.id,
            }
          : {
              ...descendant,
              depth: descendant.depth + 1,
              id: `${descendant.id}::${mapIndex}`,
              is_mapped: false,
              isMappedOpen: undefined,
              mapIndex,
              mapParent: descendant.id,
            },
      ),
    ]),
  ];
};

/** A mapped task's rows: itself, then a row per map index of the current page when it is expanded. */
const buildMappedTaskRows = ({
  expandedTaskIds,
  getPage,
  node,
  renderedLabels,
  totals,
}: { node: GridTask } & Omit<BuildMappedRowsParams, "flatNodes" | "groupLeafIds">): Array<GridTask> => {
  if (node.is_mapped !== true || node.isGroup === true || !expandedTaskIds.includes(node.id)) {
    return [node];
  }

  const taskTotal = totals.get(node.id) ?? 0;
  const page = getPage(node.id);

  return [
    { ...node, isMappedOpen: true, mapPage: page, mapPageCount: Math.ceil(taskTotal / MAPPED_PAGE_SIZE) },
    ...listedMapIndexes(taskTotal, page).map((mapIndex): GridTask => ({
      ...node,
      depth: node.depth + 1,
      id: `${node.id}::${mapIndex}`,
      is_mapped: false,
      label: mapIndexLabel(mapIndex, renderedLabels.get(`${node.id}|${mapIndex}`)),
      mapIndex,
      mapParent: node.id,
    })),
  ];
};

/**
 * Puts one row per map index of the current page under every expanded mapped task, and lists every
 * open mapped task group by map index, its tasks under each map index.
 */
export const buildMappedRows = (params: BuildMappedRowsParams): Array<GridTask> => {
  const { flatNodes, getPage, groupLeafIds, renderedLabels, totals } = params;
  const rows: Array<GridTask> = [];
  let index = 0;

  while (index < flatNodes.length) {
    const node = flatNodes[index] as GridTask;
    const groupTotal =
      groupLeafIds !== undefined && isOpenMappedGroup(node, groupLeafIds)
        ? getMappedGroupTotal(groupLeafIds.get(node.id) ?? [], totals)
        : 0;

    // Until a run has expanded a mapped group there is no map index to list, so its tasks show as before.
    if (groupLeafIds !== undefined && groupTotal > 0) {
      let end = index + 1;

      while (end < flatNodes.length && (flatNodes[end] as GridTask).depth > node.depth) {
        end += 1;
      }

      rows.push(
        ...buildMappedGroupRows({
          descendants: flatNodes.slice(index + 1, end),
          getPage,
          groupLeafIds,
          node,
          renderedLabels,
          total: groupTotal,
        }),
      );
      index = end;
    } else {
      rows.push(...buildMappedTaskRows({ ...params, node }));
      index += 1;
    }
  }

  return rows;
};

// Like the grid's task groups (`agg_state`), an instance with no state yet ranks after scheduled.
const rankState = (state: TaskInstanceState | null) => {
  const position = STATE_PRIORITY.indexOf(state ?? "success");

  if (position === -1) {
    return STATE_PRIORITY.length;
  }

  return state === null ? position - 0.5 : position;
};

/**
 * The state that sums up the instances of some tasks at one map index of one run: the most urgent
 * one, in the order the grid uses for task groups. `undefined` when none of them is loaded.
 */
export const getMappedGroupState = ({
  cells,
  mapIndex,
  runId,
  taskIds,
}: {
  cells: Map<string, TaskInstanceResponse> | undefined;
  mapIndex: number;
  runId: string;
  taskIds: Array<string>;
}): TaskInstanceState | null | undefined => {
  const states = taskIds.flatMap((taskId) => {
    const instance = cells?.get(getMappedCellKey(runId, taskId, mapIndex));

    return instance === undefined ? [] : [instance.state ?? null];
  });

  if (states.length === 0) {
    return undefined;
  }

  return states.reduce((worst, state) => (rankState(state) < rankState(worst) ? state : worst));
};

export const summarizeMappedPages = (results: Array<MappedPageResult>) => {
  const cells = new Map<string, TaskInstanceResponse>();
  const renderedLabels = new Map<string, string>();
  const totals = new Map<string, number>();

  for (const { data, taskId } of results) {
    totals.set(taskId, Math.max(totals.get(taskId) ?? 0, data?.total_entries ?? 0));
    for (const taskInstance of data?.task_instances ?? []) {
      cells.set(
        getMappedCellKey(taskInstance.dag_run_id, taskInstance.task_id, taskInstance.map_index),
        taskInstance,
      );
      // Without a map_index_template the API falls back to the bare index, which the row already shows.
      if (
        taskInstance.rendered_map_index !== null &&
        taskInstance.rendered_map_index !== String(taskInstance.map_index)
      ) {
        renderedLabels.set(
          `${taskInstance.task_id}|${taskInstance.map_index}`,
          taskInstance.rendered_map_index,
        );
      }
    }
  }

  return { cells, renderedLabels, totals };
};

/**
 * The rows Grid, Gantt and the task names share, with a row per map index under each expanded
 * mapped task and under each open mapped task group, and the task instances those rows show in each
 * run (`cells`).
 */
export const useMappedRows = ({
  dagId,
  flatNodes,
  runs,
  structure,
}: {
  dagId: string;
  flatNodes: Array<GridTask>;
  runs: Array<{ run_id: string; state?: DagRunState | null }>;
  /** The Dag structure the flat nodes come from; without it mapped task groups are not listed by map index. */
  structure?: Array<GridNodeResponse>;
}) => {
  const { expandedTaskIds, getPage } = useMappedExpansion();
  const groupLeafIds = useMemo(
    () => (structure === undefined ? undefined : collectGroupLeafIds(structure)),
    [structure],
  );

  // Every task of an open mapped group is asked for on the group's page.
  const groupTasks = flatNodes
    .filter((node) => isOpenMappedGroup(node, groupLeafIds))
    .flatMap((node) => (groupLeafIds?.get(node.id) ?? []).map((taskId) => ({ pageKey: node.id, taskId })));
  const groupTaskIds = new Set(groupTasks.map(({ taskId }) => taskId));
  const listedTasks = [
    ...flatNodes
      .filter(
        (node) =>
          node.is_mapped === true &&
          node.isGroup !== true &&
          expandedTaskIds.includes(node.id) &&
          !groupTaskIds.has(node.id),
      )
      .map((node) => ({ pageKey: node.id, taskId: node.id })),
    ...groupTasks,
  ];

  const results = useMappedTaskInstances({
    dagId,
    requests: listedTasks.flatMap(({ pageKey, taskId }) =>
      runs.map((run) => ({
        page: getPage(pageKey),
        pageKey,
        runId: run.run_id,
        runState: run.state,
        taskId,
      })),
    ),
  });

  useClampMappedPages(results);
  const { cells, renderedLabels, totals } = summarizeMappedPages(results);
  const rowsKey = [
    listedTasks.map(({ pageKey, taskId }) => `${taskId}:${getPage(pageKey)}`).join(","),
    JSON.stringify([...totals]),
    JSON.stringify([...renderedLabels]),
  ].join("|");
  const rows = useMemo(
    () => buildMappedRows({ expandedTaskIds, flatNodes, getPage, groupLeafIds, renderedLabels, totals }),
    // The maps are rebuilt every render, so the key stands in for what they hold.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [flatNodes, groupLeafIds, rowsKey],
  );

  return { cells, rows };
};

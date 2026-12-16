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

import type { DagRunState, TaskInstanceResponse } from "openapi/requests/types.gen";

import { useClampMappedPages, useMappedExpansion } from "src/hooks/useMappedExpansion";
import { useMappedTaskInstances, type MappedPageResult } from "src/queries/useMappedTaskInstances";

import { MAPPED_PAGE_SIZE } from "./constants";
import type { GridTask } from "./utils";

export const getMappedCellKey = (runId: string, taskId: string, mapIndex: number) =>
  `${runId}|${taskId}|${mapIndex}`;

type BuildMappedRowsParams = {
  expandedTaskIds: Array<string>;
  flatNodes: Array<GridTask>;
  getPage: (taskId: string) => number;
  /** The display label of a map index, when any run has rendered one. */
  renderedLabels: Map<string, string>;
  /** Map index count per mapped task: the most any listed run has. */
  totals: Map<string, number>;
};

/** Puts one row per map index of the current page under every expanded mapped task. */
export const buildMappedRows = ({
  expandedTaskIds,
  flatNodes,
  getPage,
  renderedLabels,
  totals,
}: BuildMappedRowsParams): Array<GridTask> =>
  flatNodes.flatMap((node) => {
    if (node.is_mapped !== true || node.isGroup === true || !expandedTaskIds.includes(node.id)) {
      return [node];
    }

    const total = totals.get(node.id) ?? 0;
    const pageCount = Math.ceil(total / MAPPED_PAGE_SIZE);
    const page = getPage(node.id);
    const first = page * MAPPED_PAGE_SIZE;
    const mapIndexes = Array.from(
      { length: Math.max(0, Math.min(MAPPED_PAGE_SIZE, total - first)) },
      (_, offset) => first + offset,
    );

    return [
      { ...node, isMappedOpen: true, mapPage: page, mapPageCount: pageCount },
      ...mapIndexes.map((mapIndex): GridTask => ({
        ...node,
        depth: node.depth + 1,
        id: `${node.id}::${mapIndex}`,
        is_mapped: false,
        // Leading with the index keeps rows apart when a long rendered label is truncated.
        label: [`[${mapIndex}]`, renderedLabels.get(`${node.id}|${mapIndex}`)].filter(Boolean).join(" "),
        mapIndex,
        mapParent: node.id,
      })),
    ];
  });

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
 * mapped task, and the task instances those rows show in each run (`cells`).
 */
export const useMappedRows = ({
  dagId,
  flatNodes,
  runs,
}: {
  dagId: string;
  flatNodes: Array<GridTask>;
  runs: Array<{ run_id: string; state?: DagRunState | null }>;
}) => {
  const { expandedTaskIds, getPage } = useMappedExpansion();
  const listedTaskIds = flatNodes
    .filter((node) => node.is_mapped === true && node.isGroup !== true && expandedTaskIds.includes(node.id))
    .map((node) => node.id);

  const results = useMappedTaskInstances({
    dagId,
    requests: listedTaskIds.flatMap((taskId) =>
      runs.map((run) => ({ page: getPage(taskId), runId: run.run_id, runState: run.state, taskId })),
    ),
  });

  useClampMappedPages(results);
  const { cells, renderedLabels, totals } = summarizeMappedPages(results);
  const rowsKey = [
    listedTaskIds.map((taskId) => `${taskId}:${getPage(taskId)}`).join(","),
    JSON.stringify([...totals]),
    JSON.stringify([...renderedLabels]),
  ].join("|");
  const rows = useMemo(
    () => buildMappedRows({ expandedTaskIds, flatNodes, getPage, renderedLabels, totals }),
    // The maps are rebuilt every render, so the key stands in for what they hold.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [flatNodes, rowsKey],
  );

  return { cells, rows };
};

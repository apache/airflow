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
import {
  UseGetDagDetailsKeyFn,
  UseGetDagRunsKeyFn,
  useGetDagRunStateCountsUiKey,
  useGetDagsUiKey,
  UseGetDagStructureKeyFn,
  useGetExtraLinksKey,
  UseGetGanttDataKeyFn,
  UseGetGridRunsKeyFn,
  UseGetLatestRunInfoKeyFn,
  useGetLogKey,
  useGetLoopHistoryKey,
  useGetLoopSummaryKey,
  UseGetMappedTaskInstanceKeyFn,
  useGetMappedTaskInstancesKey,
  useGetRecentTaskInstanceStateCountsUiKey,
  UseGetTaskInstanceKeyFn,
  UseGetTaskInstancesKeyFn,
  useGetTaskInstanceTryDetailsKey,
} from "openapi/queries";
import type { GetTaskInstanceData } from "openapi/requests/types.gen";

export const gridQueryKeys = (dagId: string) => {
  const path = { dag_id: dagId };

  return [
    UseGetGridRunsKeyFn({ path }),
    // Partial paths match every group, run and task belonging to this Dag.
    [useGetLoopSummaryKey, { path }],
    [useGetLoopHistoryKey, { path }],
    // Structure is topology only, so it's invalidated on run changes here rather than polled.
    UseGetDagStructureKeyFn({ path }),
    UseGetDagDetailsKeyFn({ path }),
    UseGetLatestRunInfoKeyFn({ path }),
    UseGetDagRunsKeyFn({ path }),
    UseGetTaskInstancesKeyFn({ path: { ...path, dag_run_id: "~" } }),
    [useGetMappedTaskInstancesKey, { path }],
  ] as const;
};

/** The breadcrumb and the task detail view cache the same instance under different endpoints. */
export const taskInstanceQueryKeys = (path: GetTaskInstanceData["path"], mapIndex = -1) =>
  [
    UseGetTaskInstanceKeyFn({ path }),
    UseGetMappedTaskInstanceKeyFn({ path: { ...path, map_index: mapIndex } }),
  ] as const;

/** Omit filters to match every Gantt query for the run, including expanded map indexes. */
export const ganttQueryKey = (dagId: string, runId: string) =>
  UseGetGanttDataKeyFn({ path: { dag_id: dagId, run_id: runId } });

/** Prefix keys for the Dag cards on the Dags list, which a change to a Dag run leaves stale. */
export const dagListQueryKeys = [
  [useGetDagsUiKey],
  [useGetDagRunStateCountsUiKey],
  [useGetRecentTaskInstanceStateCountsUiKey],
] as const;

/** Prefix keys for per-attempt TI caches that become stale after any mutation. */
export const tiPerAttemptQueryKeys = [
  [useGetLogKey],
  [useGetExtraLinksKey],
  [useGetTaskInstanceTryDetailsKey],
] as const;

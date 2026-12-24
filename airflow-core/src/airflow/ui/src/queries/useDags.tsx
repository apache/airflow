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
import { useGetDagsUi } from "openapi/queries";
import type { DagRunState, DagSchedulingState } from "openapi/requests/types.gen";

import { isStatePending, useAutoRefresh } from "src/utils";

export const useDags = ({
  advancedSearch = false,
  bundleName,
  dagDisplayNamePattern,
  dagIdPattern,
  dagRunsLimit,
  dagRunState,
  dagRunStateWithinHours,
  excludeStale = true,
  hasAssetSchedule,
  hasImportErrors,
  isFavorite,
  lastDagRunState,
  limit,
  offset,
  orderBy,
  owners,
  paused,
  pendingHitl,
  relativeFilelocPrefix,
  schedulingState,
  tags,
  tagsMatchMode,
  teams,
  timetableType,
}: {
  advancedSearch?: boolean;
  bundleName?: string;
  dagDisplayNamePattern?: string;
  dagIdPattern?: string;
  dagRunsLimit: number;
  dagRunState?: DagRunState;
  dagRunStateWithinHours?: number;
  excludeStale?: boolean;
  hasAssetSchedule?: boolean;
  hasImportErrors?: boolean;
  isFavorite?: boolean;
  lastDagRunState?: DagRunState;
  limit?: number;
  offset?: number;
  orderBy?: Array<string>;
  owners?: Array<string>;
  paused?: boolean;
  pendingHitl?: boolean;
  relativeFilelocPrefix?: string;
  schedulingState?: DagSchedulingState;
  tags?: Array<string>;
  tagsMatchMode?: "all" | "any";
  teams?: Array<string>;
  timetableType?: Array<string>;
}) => {
  const refetchInterval = useAutoRefresh({});

  const { data, error, isLoading } = useGetDagsUi(
    {
      query: {
        ...(advancedSearch
          ? { dag_display_name_pattern: dagDisplayNamePattern, dag_id_pattern: dagIdPattern }
          : {
              dag_display_name_prefix_pattern: dagDisplayNamePattern,
              dag_id_prefix_pattern: dagIdPattern,
            }),
        bundle_name: bundleName,
        dag_run_state: dagRunState,
        dag_run_state_within_hours: dagRunStateWithinHours,
        dag_runs_limit: dagRunsLimit,
        exclude_stale: excludeStale,
        has_asset_schedule: hasAssetSchedule,
        has_import_errors: hasImportErrors,
        has_pending_actions: pendingHitl,
        is_favorite: isFavorite,
        last_dag_run_state: lastDagRunState,
        limit,
        offset,
        order_by: orderBy,
        owners,
        paused,
        relative_fileloc_prefix: relativeFilelocPrefix,
        scheduling_state: schedulingState,
        tags,
        tags_match_mode: tagsMatchMode,
        teams,
        timetable_type: timetableType,
      },
    },
    undefined,
    {
      // Filter changes swap the query key, which would otherwise drop the list to skeletons
      placeholderData: (prev) => prev,
      refetchInterval: (query) =>
        refetchInterval !== false &&
        (query.state.data?.dags.some(
          (dag) =>
            dag.scheduling_state === "draining" ||
            (!dag.is_paused && dag.latest_dag_runs.some((dagRun) => isStatePending(dagRun.state))),
        )
          ? refetchInterval
          : refetchInterval * 10),
    },
  );

  return {
    data,
    error,
    isLoading,
  };
};

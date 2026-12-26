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
import { useEffect, useRef } from "react";

import { useParams, useSearchParams } from "react-router-dom";

import { useGetDagRun, useGetLoopSummary } from "openapi/queries";

import { SearchParamsKeys } from "src/constants/searchParams";
import { isStatePending, useAutoRefresh } from "src/utils";

import { useIsLoopGroup } from "./useIsLoopGroup";

/** Runtime summary of a looped Task Group; polls while the Dag run is pending. */
export const useLoopSummary = ({
  dagId,
  groupId,
  runId,
}: {
  dagId: string;
  groupId: string;
  runId: string;
}) => {
  const refetchInterval = useAutoRefresh({ dagId });
  const [searchParams] = useSearchParams();
  const { taskId } = useParams();
  const isLoopGroup = useIsLoopGroup(groupId);
  const { data: dagRun } = useGetDagRun({ path: { dag_id: dagId, dag_run_id: runId } }, undefined, {
    enabled: Boolean(dagId) && Boolean(runId),
    refetchInterval: (query) => isStatePending(query.state.data?.state) && refetchInterval,
  });
  const isRunPending = isStatePending(dagRun?.state);
  const enabled = Boolean(dagId) && Boolean(groupId) && Boolean(runId) && isLoopGroup;

  // A task's region identifies its row. Only a group page can pin a loop invocation.
  const loopRegionId = taskId === undefined ? searchParams.get(SearchParamsKeys.REGION_ID) : null;
  const path = { dag_id: dagId, group_id: groupId, run_id: runId };

  const summaryQuery = useGetLoopSummary(
    loopRegionId === null ? { path } : { path, query: { loop_region_id: loopRegionId } },
    undefined,
    {
      enabled,
      refetchInterval: isRunPending && refetchInterval,
      retry: false,
    },
  );

  // Polling stops as soon as the run is terminal; fetch once more so the final iteration states land.
  const wasPendingRef = useRef(false);
  const { refetch } = summaryQuery;

  useEffect(() => {
    if (wasPendingRef.current && !isRunPending && enabled) {
      void refetch();
    }
    wasPendingRef.current = isRunPending;
  }, [enabled, isRunPending, refetch]);

  return summaryQuery;
};

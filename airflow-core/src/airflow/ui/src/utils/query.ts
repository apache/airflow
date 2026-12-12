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
import type { QueryState } from "@tanstack/react-query";

import { useDagRunServiceGetDagRuns, useDagServiceGetDagDetails } from "openapi/queries";
import type { TaskInstanceState } from "openapi/requests/types.gen";

import { useConfig } from "src/queries/useConfig";
import { getErrorStatus } from "src/utils/errorHandling";

export const isStatePending = (state?: TaskInstanceState | null) =>
  state === "awaiting_input" ||
  state === "deferred" ||
  state === "scheduled" ||
  state === "running" ||
  state === "up_for_reschedule" ||
  state === "up_for_retry" ||
  state === "queued" ||
  state === "restarting" ||
  !Boolean(state);

/**
 * Stop polling on a client error other than 429, which asking again will not fix, such as a resource that is
 * gone (404) or may not be read (403); the query client does not retry those either. Any other error, such as
 * the API server restarting, passes: a callback that stops on every error never polls again after it.
 */
export const getRefetchIntervalUnlessClientError = (
  { error, status }: Pick<QueryState<unknown, unknown>, "error" | "status">,
  refetchInterval: number | false,
): number | false => {
  const errorStatus = status === "error" ? getErrorStatus(error) : undefined;
  const isClientError =
    errorStatus !== undefined && errorStatus >= 400 && errorStatus < 500 && errorStatus !== 429;

  return isClientError ? false : refetchInterval;
};

// checkPendingRuns=false assumes that the component is already handling pending, setting to true will have useAutoRefresh handle it
export const useAutoRefresh = ({
  checkPendingRuns = false,
  dagId,
}: {
  checkPendingRuns?: boolean;
  dagId?: string;
}) => {
  const autoRefreshInterval = useConfig("auto_refresh_interval") as number | undefined;
  const { data: dag } = useDagServiceGetDagDetails(
    {
      dagId: dagId ?? "",
    },
    undefined,
    { enabled: dagId !== undefined },
  );

  const { data: dagRunData } = useDagRunServiceGetDagRuns(
    {
      dagId: dagId ?? "~",
      // Only the count is needed. Fetching a row can make Postgres scan dag_run from its oldest run.
      limit: 0,
      state: ["running", "queued"],
    },
    undefined,
    // Scale back refetching to 10x longer if there are no pending runs (eg: every 3 secs for active runs, otherwise 30 secs)
    {
      enabled: checkPendingRuns,
      refetchInterval: (query) =>
        autoRefreshInterval !== undefined &&
        ((query.state.data?.total_entries ?? 0) > 0
          ? autoRefreshInterval * 1000
          : autoRefreshInterval * 10 * 1000),
    },
  );

  const pendingRuns = !checkPendingRuns || (dagRunData?.total_entries ?? 0) > 0;

  const paused = Boolean(dagId) && dag?.is_paused;

  const canRefresh = autoRefreshInterval !== undefined && !paused && pendingRuns;

  // eslint-disable-next-line @typescript-eslint/no-unnecessary-type-assertion
  return (canRefresh && autoRefreshInterval * 1000) as number | false;
};

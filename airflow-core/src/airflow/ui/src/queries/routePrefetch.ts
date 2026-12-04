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
import type { QueryClient } from "@tanstack/react-query";
import type { LoaderFunctionArgs, ShouldRevalidateFunctionArgs } from "react-router-dom";

import { ensureUseTaskInstanceServiceGetMappedTaskInstanceData } from "openapi/queries/ensureQueryData";
import {
  prefetchUseDagRunServiceGetDagRun,
  prefetchUseDagServiceGetDag,
  prefetchUseDagServiceGetDagDetails,
  prefetchUseDagServiceGetLatestRunInfo,
  prefetchUseTaskInstanceServiceGetLog,
} from "openapi/queries/prefetch";

import { DEFAULT_TASK_INSTANCE_TAB_KEY } from "src/constants/localStorage";
import { SearchParamsKeys } from "src/constants/searchParams";
import { DEFAULT_TASK_INSTANCE_TAB_PATHS, type DefaultTaskInstanceTab } from "src/constants/tab";

// Route loaders run in parallel with the root loader (the UI config), so these requests start while the app
// loads instead of after the page's first render. Each one uses the generated prefetch helpers, so its query
// key is the one the page's own query builds and the page renders from the cache. The loaders do not wait for
// their requests and never fail, so they do not delay or break rendering; a page whose query ends up with a
// different key only sends its own request, as it does without the loaders.

// The only URL parameters that change the task instance or log query keys. Others, such as the Logs tab's
// log level and source filters, leave the keys unchanged.
const ATTEMPT_SEARCH_PARAMS = [
  SearchParamsKeys.TRY_NUMBER,
  SearchParamsKeys.REGION_ID,
  SearchParamsKeys.REGION_INDEX,
] as const;

const hasAttemptSearchParams = (request: Request) => {
  const { searchParams } = new URL(request.url);

  return ATTEMPT_SEARCH_PARAMS.some((key) => searchParams.has(key));
};

export const shouldRevalidateRoutePrefetch = ({ currentParams, nextParams }: ShouldRevalidateFunctionArgs) =>
  currentParams.dagId !== nextParams.dagId ||
  currentParams.runId !== nextParams.runId ||
  currentParams.taskId !== nextParams.taskId ||
  currentParams.mapIndex !== nextParams.mapIndex;

export const createDagLoader =
  (queryClient: QueryClient) =>
  ({ params }: LoaderFunctionArgs) => {
    const { dagId = "" } = params;

    void prefetchUseDagServiceGetDag(queryClient, { dagId });
    void prefetchUseDagServiceGetDagDetails(queryClient, { dagId });
    void prefetchUseDagServiceGetLatestRunInfo(queryClient, { dagId });

    return null;
  };

export const createRunLoader =
  (queryClient: QueryClient) =>
  ({ params }: LoaderFunctionArgs) => {
    const { dagId = "", runId = "" } = params;

    void prefetchUseDagServiceGetDag(queryClient, { dagId });
    // The breadcrumb's query, which every run and task page renders.
    void prefetchUseDagServiceGetDagDetails(queryClient, { dagId });
    void prefetchUseDagRunServiceGetDagRun(queryClient, { dagId, dagRunId: runId });

    return null;
  };

const defaultTabIsLogs = () => {
  let stored: unknown = "logs";

  try {
    const raw = globalThis.localStorage.getItem(DEFAULT_TASK_INSTANCE_TAB_KEY);

    stored = raw === null ? "logs" : (JSON.parse(raw) as unknown);
  } catch {
    // Unreadable storage: the page falls back to the Logs tab, and so does this check.
  }

  return (
    typeof stored !== "string" ||
    !(stored in DEFAULT_TASK_INSTANCE_TAB_PATHS) ||
    DEFAULT_TASK_INSTANCE_TAB_PATHS[stored as DefaultTaskInstanceTab] === ""
  );
};

// The log request needs the task instance's try number: fetch the task instance, then its log. Only for the
// current try at the default coordinates (no try_number, region_id or region_index in the URL), which is
// what the Logs tab requests when nothing in the URL pins another attempt or loop iteration.
export const createTaskLogsLoader =
  (queryClient: QueryClient, { isDefaultTab }: { isDefaultTab: boolean }) =>
  ({ params, request }: LoaderFunctionArgs) => {
    const { dagId = "", mapIndex = "-1", runId = "", taskId = "" } = params;
    const parsedMapIndex = Number(mapIndex);

    if (
      hasAttemptSearchParams(request) ||
      Number.isNaN(parsedMapIndex) ||
      (isDefaultTab && !defaultTabIsLogs())
    ) {
      return null;
    }

    void ensureUseTaskInstanceServiceGetMappedTaskInstanceData(queryClient, {
      dagId,
      dagRunId: runId,
      mapIndex: parsedMapIndex,
      taskId,
    })
      .then((taskInstance) =>
        // Like the Logs tab: no log request for a try that has not started yet.
        taskInstance.try_number < 1 || taskInstance.state === null || taskInstance.state === "up_for_retry"
          ? undefined
          : prefetchUseTaskInstanceServiceGetLog(queryClient, {
              accept: "application/x-ndjson",
              dagId,
              dagRunId: taskInstance.dag_run_id,
              mapIndex: taskInstance.map_index,
              // Passed as the Logs tab passes them, so the query keys match.
              regionId: taskInstance.region_id,
              regionIndex: taskInstance.region_index,
              taskId: taskInstance.task_id,
              tryNumber: taskInstance.try_number,
            }),
      )
      .catch(() => undefined);

    return null;
  };

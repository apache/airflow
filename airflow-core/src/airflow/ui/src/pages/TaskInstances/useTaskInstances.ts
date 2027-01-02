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

import { type QueryClient, type QueryFilters, useQueryClient } from "@tanstack/react-query";

import {
  useDagRunServiceGetDagRun,
  useTaskInstanceServiceGetTaskInstances,
  useTaskInstanceServiceGetTaskInstancesKey,
} from "openapi/queries";
import type { GetTaskInstancesData } from "openapi/requests/types.gen";

import { isStatePending, useAutoRefresh } from "src/utils";

const cancelInactivePages = (client: QueryClient, { dagId, dagRunId }: GetTaskInstancesData) => {
  if (dagRunId !== "~") {
    void client.cancelQueries({
      queryKey: [useTaskInstanceServiceGetTaskInstancesKey, { dagId, dagRunId }],
      type: "inactive",
    });
  }
};

export const useTaskInstances = (params: GetTaskInstancesData) => {
  const { dagId, dagRunId } = params;
  const singleRun = dagRunId !== "~";
  const interval = useAutoRefresh({});
  const runInterval = useAutoRefresh({ dagId: singleRun ? dagId : undefined });
  const client = useQueryClient();
  const { data: run, isError } = useDagRunServiceGetDagRun({ dagId, dagRunId }, undefined, {
    enabled: singleRun,
    staleTime: 0,
  });
  const pending = run !== undefined && isStatePending(run.state);
  const list = useTaskInstanceServiceGetTaskInstances(params, undefined, {
    placeholderData: (prev) => prev,
    refetchInterval: ({ state }) => {
      if (state.data?.task_instances.some((task) => isStatePending(task.state))) {
        return interval;
      }

      // A filter or page boundary can hide all unfinished tasks.
      return singleRun && pending && !isError && state.status === "success" ? runInterval : false;
    },
    ...(singleRun && { staleTime: 0 }),
  });

  const previous = useRef({ dagId, dagRunId, run });

  useEffect(() => () => cancelInactivePages(client, previous.current), [client]);

  useEffect(() => {
    const last = previous.current;

    previous.current = { dagId, dagRunId, run };
    // On a route change the old query is still subscribed during effect cleanup.
    if (last.dagId !== dagId || last.dagRunId !== dagRunId) {
      cancelInactivePages(client, last);

      return;
    }
    if (!singleRun || !run || pending) {
      return;
    }

    // A short rerun can finish between two polls with the same terminal state.
    if (last.run?.state === run.state && last.run.end_date === run.end_date) {
      return;
    }

    const queryKey = [useTaskInstanceServiceGetTaskInstancesKey, { dagId, dagRunId }];
    const active: QueryFilters = {
      predicate: (query) => query.state.fetchFailureCount === 0,
      queryKey,
      type: "active",
    };

    cancelInactivePages(client, last);
    // refetchQueries alone can reuse an in-flight first read. Replace it synchronously
    // so callers awaiting the original read wait for the new result.
    void client.cancelQueries(active, { revert: false, silent: true });
    void client.refetchQueries(active);
  }, [client, dagId, dagRunId, pending, run, singleRun]);

  return list;
};

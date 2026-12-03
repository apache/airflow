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
import { useQueries, type Query } from "@tanstack/react-query";
import dayjs from "dayjs";

import { UseTaskInstanceServiceGetTaskInstancesKeyFn } from "openapi/queries/common";
import { TaskInstanceService } from "openapi/requests/services.gen";
import type { TaskInstanceCollectionResponse, TaskOutletAssetReference } from "openapi/requests/types.gen";

import { isStatePending, useAutoRefresh } from "src/utils";

/**
 * The task instance from the newest Dag run among an asset's producing tasks.
 *
 * An asset event exists only once a producing task has succeeded, so the asset's events say
 * nothing about a producer that failed or is still running. This reads it from the task instead.
 * For a mapped task it is one map index of that run, not the state of the whole expansion.
 */
export const useLastProducingTaskRun = (producingTasks: Array<TaskOutletAssetReference>) => {
  const refetchInterval = useAutoRefresh({});

  const results = useQueries({
    queries: producingTasks.map(({ dag_id: dagId, task_id: taskId }) => {
      const params = {
        // Cursor mode caps the count the API runs for total_entries, which is not read here.
        cursor: "",
        dagId,
        dagRunId: "~",
        limit: 1,
        // Ordered by the run rather than by start_date, which is null for a task instance that
        // never started (upstream_failed, skipped) and sorts differently per database.
        orderBy: ["-run_after"],
        taskId,
      };

      return {
        queryFn: () => TaskInstanceService.getTaskInstances(params),
        queryKey: UseTaskInstanceServiceGetTaskInstancesKeyFn(params),
        refetchInterval: (query: Query<TaskInstanceCollectionResponse>) =>
          query.state.data?.task_instances.some((ti) => isStatePending(ti.state)) ? refetchInterval : false,
      };
    }),
  });

  // A lookup that is still loading or has failed may be the one holding the newest run, so
  // answer nothing rather than an older run from another producing task.
  if (results.some((result) => !result.isSuccess)) {
    return undefined;
  }

  // Compared as dates: the API drops zero fractional seconds, so the strings do not sort.
  // Producing tasks of one Dag run tie, and there the one that has not succeeded goes first: it
  // is the one the asset's events do not show.
  const [newest] = results
    .flatMap((result) => result.data?.task_instances ?? [])
    .sort(
      (left, right) =>
        dayjs(right.run_after).diff(left.run_after) ||
        Number(right.state !== "success") - Number(left.state !== "success"),
    );

  return newest;
};

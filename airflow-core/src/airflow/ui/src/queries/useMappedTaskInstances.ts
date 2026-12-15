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
import { useQueries } from "@tanstack/react-query";

import { UseTaskInstanceServiceGetMappedTaskInstancesKeyFn } from "openapi/queries/common";
import { TaskInstanceService } from "openapi/requests/services.gen";
import type { DagRunState, TaskInstanceCollectionResponse } from "openapi/requests/types.gen";

import { MAPPED_PAGE_SIZE } from "src/layouts/Details/Grid/constants";

import { isStatePending, useAutoRefresh } from "src/utils";

export type MappedPageRequest = {
  page: number;
  /** Whose page this is: the mapped task's own id, or that of the mapped task group listing it. */
  pageKey?: string;
  runId: string;
  runState?: DagRunState | null | undefined;
  taskId: string;
};

export type MappedPageResult = {
  data: TaskInstanceCollectionResponse | undefined;
  /** The data is an earlier page or run's, shown while this one loads. */
  isPlaceholderData: boolean;
} & MappedPageRequest;

/** One page of map indexes for each mapped task and run asked for, in the order asked. */
export const useMappedTaskInstances = ({
  dagId,
  requests,
}: {
  dagId: string;
  requests: Array<MappedPageRequest>;
}): Array<MappedPageResult> => {
  const refetchInterval = useAutoRefresh({ dagId });

  return useQueries({
    queries: requests.map(({ page, runId, runState, taskId }) => {
      const params = {
        dagId,
        dagRunId: runId,
        limit: MAPPED_PAGE_SIZE,
        offset: page * MAPPED_PAGE_SIZE,
        orderBy: ["map_index"],
        taskId,
      };

      return {
        placeholderData: (previous: TaskInstanceCollectionResponse | undefined) => previous,
        queryFn: () => TaskInstanceService.getMappedTaskInstances(params),
        queryKey: UseTaskInstanceServiceGetMappedTaskInstancesKeyFn(params),
        // A finished run's map indexes only change when cleared, and clearing invalidates them.
        refetchInterval: (query: { state: { data?: TaskInstanceCollectionResponse } }) =>
          isStatePending(runState) ||
          query.state.data?.task_instances.some((taskInstance) => isStatePending(taskInstance.state)) === true
            ? refetchInterval
            : false,
      };
    }),
  }).map((result, index) => ({
    ...(requests[index] as MappedPageRequest),
    data: result.data,
    isPlaceholderData: result.isPlaceholderData,
  }));
};

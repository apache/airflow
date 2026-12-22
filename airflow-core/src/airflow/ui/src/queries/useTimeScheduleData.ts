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

import { experimental_streamedQuery as streamedQuery, useQuery } from "@tanstack/react-query";

import { OpenAPI } from "openapi/requests/core/OpenAPI";
import type { TimeScheduleBatch } from "openapi/requests/types.gen";

import { useAutoRefresh } from "src/utils";
import { readNDJSONStream } from "src/utils/readNDJSONStream";

const MIN_REFRESH_INTERVAL = 30_000;

const streamTimeSchedule = async function* (streamQuery: string, signal: AbortSignal) {
  const response = await fetch(`${OpenAPI.BASE}/ui/time-schedule?${streamQuery}`, { signal });

  if (!response.ok || !response.body) {
    throw new Error(`Time Schedule request failed with status ${response.status}`);
  }
  for await (const batches of readNDJSONStream<TimeScheduleBatch>(response.body, signal)) {
    for (const batch of batches) {
      if (batch.type === "error") {
        throw new Error("Time Schedule stream failed");
      }
      yield batch;
      if (batch.type === "complete") {
        return;
      }
    }
  }
  throw new Error("Time Schedule stream ended unexpectedly");
};

export const useTimeScheduleData = (streamQuery: string) => {
  const interval = useAutoRefresh({ checkPendingRuns: true });
  const wasActive = useRef(false);
  const query = useQuery({
    queryFn: streamedQuery<TimeScheduleBatch>({
      refetchMode: "replace",
      streamFn: ({ signal }) => streamTimeSchedule(streamQuery, signal),
    }),
    queryKey: ["time-schedule", streamQuery],
    refetchInterval: interval === false ? false : Math.max(interval, MIN_REFRESH_INTERVAL),
    refetchIntervalInBackground: false,
    retry: false,
  });
  const { refetch } = query;

  // The last run may finish before the next scheduled refresh.
  useEffect(() => {
    if (wasActive.current && interval === false) {
      void refetch({ cancelRefetch: false });
    }
    wasActive.current = interval !== false;
  }, [interval, refetch]);

  return {
    error: query.error,
    isLoading: query.isPending,
    isTruncated: query.data?.at(-1)?.is_truncated,
    runs: query.isError ? [] : (query.data?.flatMap((batch) => batch.items ?? []) ?? []),
  };
};

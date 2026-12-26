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

import { calculateAverageTaskDurations } from "src/components/Graph/historicalTaskDurations";

import { useGridRuns } from "src/queries/useGridRuns";
import { useGridTiSummariesStream } from "src/queries/useGridTISummaries";

export const useHistoricalTaskDurations = (
  dagId: string,
  versionNumber: number | undefined,
  enabled: boolean,
) => {
  const {
    data: runs,
    isError,
    isLoading,
  } = useGridRuns(
    {
      dagRunState: "success",
      limit: 10,
    },
    {
      autoRefresh: false,
      enabled: enabled && versionNumber !== undefined,
    },
  );

  const runIds = enabled && versionNumber !== undefined ? (runs?.map((run) => run.run_id) ?? []) : [];

  const {
    isError: isHistoryError,
    isLoading: isHistoryLoading,
    summariesByRunId,
  } = useGridTiSummariesStream({
    dagId,
    runIds,
  });

  const summaries = runIds.flatMap((runId) => {
    const summary = summariesByRunId.get(runId);

    return summary?.dag_id === dagId ? [summary] : [];
  });

  const instances = summaries.flatMap((summary) => summary.task_instances);

  const durations =
    versionNumber === undefined
      ? new Map<string, number>()
      : calculateAverageTaskDurations(instances, versionNumber);

  const hasError =
    isError || isHistoryError || (!isLoading && !isHistoryLoading && summaries.length !== runIds.length);

  return {
    durations,
    isError: enabled && hasError,
    isLoading: enabled && !hasError && (isLoading || isHistoryLoading),
  };
};

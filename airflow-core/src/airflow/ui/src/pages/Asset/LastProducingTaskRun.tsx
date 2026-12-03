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
import { HStack } from "@chakra-ui/react";
import { useTranslation } from "react-i18next";

import { useDagRunServiceGetDagRun } from "openapi/queries";
import type {
  LightGridTaskInstanceSummary,
  TaskInstanceResponse,
  TaskInstanceState,
} from "openapi/requests/types.gen";

import { RouterLink } from "src/system-components";

import { StateBadge } from "src/components/StateBadge";
import TaskInstanceTooltip from "src/components/TaskInstanceTooltip";
import Time from "src/components/Time";

import { useGridTiSummariesStream } from "src/queries/useGridTISummaries";
import { isStatePending, useAutoRefresh } from "src/utils";
import { buildTaskInstanceUrl, getTaskInstanceLink } from "src/utils/links";

type TaskRunLinkProps = {
  readonly datetime: string;
  readonly runId: string;
  readonly state: TaskInstanceState | null;
  readonly taskInstance: LightGridTaskInstanceSummary | TaskInstanceResponse;
  readonly to: string;
};

const TaskRunLink = ({ datetime, runId, state, taskInstance, to }: TaskRunLinkProps) => {
  const { t: translate } = useTranslation("common");

  return (
    <TaskInstanceTooltip runId={runId} taskInstance={taskInstance}>
      <RouterLink to={to}>
        <HStack gap={2}>
          <StateBadge state={state}>{translate(`states.${state ?? "no_status"}`)}</StateBadge>
          <Time datetime={datetime} />
        </HStack>
      </RouterLink>
    </TaskInstanceTooltip>
  );
};

// A mapped task has one instance per map index, so the single instance the caller holds says
// little about the run. The grid summary carries the state of the whole expansion.
const MappedTaskRun = ({ taskInstance }: { readonly taskInstance: TaskInstanceResponse }) => {
  const { dag_id: dagId, dag_run_id: dagRunId, task_id: taskId } = taskInstance;
  const refetchInterval = useAutoRefresh({});

  // The run's state keeps the summary refreshing for as long as the run is in progress.
  const { data: dagRun } = useDagRunServiceGetDagRun({ dagId, dagRunId }, undefined, {
    refetchInterval: (query) => (isStatePending(query.state.data?.state) ? refetchInterval : false),
  });
  const { summariesByRunId } = useGridTiSummariesStream({
    dagId,
    runIds: [dagRunId],
    states: [dagRun?.state],
  });
  const summary = summariesByRunId.get(dagRunId)?.task_instances.find((ti) => ti.task_id === taskId);

  if (summary === undefined) {
    return undefined;
  }

  // max_end_date is set as soon as one map index finishes, so it is no end time while others run.
  const endDate = isStatePending(summary.state) ? undefined : summary.max_end_date;

  return (
    <TaskRunLink
      datetime={endDate ?? summary.min_start_date ?? taskInstance.run_after}
      runId={dagRunId}
      state={summary.state}
      taskInstance={summary}
      to={buildTaskInstanceUrl({ currentPathname: "", dagId, isMapped: true, runId: dagRunId, taskId })}
    />
  );
};

export const LastProducingTaskRun = ({ taskInstance }: { readonly taskInstance: TaskInstanceResponse }) =>
  taskInstance.map_index >= 0 ? (
    <MappedTaskRun taskInstance={taskInstance} />
  ) : (
    <TaskRunLink
      datetime={taskInstance.end_date ?? taskInstance.start_date ?? taskInstance.run_after}
      runId={taskInstance.dag_run_id}
      state={taskInstance.state}
      taskInstance={taskInstance}
      to={getTaskInstanceLink(taskInstance)}
    />
  );

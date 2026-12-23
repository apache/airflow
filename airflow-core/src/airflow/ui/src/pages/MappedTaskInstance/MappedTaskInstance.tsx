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
import { useTranslation } from "react-i18next";
import { MdDetails, MdOutlineTask } from "react-icons/md";
import { useParams } from "react-router-dom";

import { useDagRunServiceGetDagRun } from "openapi/queries";

import { DetailsPanel } from "src/layouts/Details/DetailsPanel";

import { HeaderCardSkeleton } from "src/components/HeaderCardSkeleton";

import { useGridTiSummariesStream } from "src/queries/useGridTISummaries.ts";
import { formatNumber, useDocumentTitle } from "src/utils";

import { TASK_INSTANCE_STAT_SKELETON } from "../TaskInstance/headerSkeleton";
import { Header } from "./Header";

export const MappedTaskInstance = () => {
  const { dagId = "", runId = "", taskId = "" } = useParams();
  const { i18n, t: translate } = useTranslation("dag");

  useDocumentTitle(taskId);

  // Pass the run state so the summaries stream keeps auto-refreshing while the run is running;
  // without it the Header and Details tab would freeze on the first fetch.
  const { data: dagRun } = useDagRunServiceGetDagRun({ dagId, dagRunId: runId }, undefined, {
    enabled: Boolean(runId),
  });
  const { summariesByRunId } = useGridTiSummariesStream({
    dagId,
    runIds: runId ? [runId] : [],
    states: dagRun ? [dagRun.state] : undefined,
  });
  const gridTISummaries = summariesByRunId.get(runId);

  const taskInstance = gridTISummaries?.task_instances.find((instance) => instance.task_id === taskId);
  let taskCount: number = 0;

  Object.entries(taskInstance?.child_states ?? {}).forEach(([, count]) => {
    taskCount += count;
  });

  const tabs = [
    {
      icon: <MdOutlineTask />,
      label: `${translate("tabs.taskInstances")} [${formatNumber(taskCount, i18n.language)}]`,
      value: "",
    },
    { icon: <MdDetails />, label: translate("tabs.details"), value: "details" },
  ];

  return (
    <DetailsPanel outletContext={taskInstance} tabs={tabs}>
      {gridTISummaries === undefined ? (
        <HeaderCardSkeleton stats={TASK_INSTANCE_STAT_SKELETON} type="taskInstance" />
      ) : undefined}
      {taskInstance === undefined ? undefined : <Header taskInstance={taskInstance} />}
    </DetailsPanel>
  );
};
